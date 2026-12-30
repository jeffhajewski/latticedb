use core::borrow::Borrow;
use core::ffi::{c_char, CStr};
use std::collections::{BTreeMap, HashMap};
use std::ffi::CString;
use std::path::Path;
use std::slice;

use crate::error::{check, LatticeError, Result};
use crate::ffi;
use crate::txn::{EdgeId, NodeId, Transaction};
use crate::value::{decode_lpr1, Value, ValueArena};

/// Commit durability policy for the write-ahead log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncMode {
    /// Defer to `$LATTICE_SYNC_MODE`, or `Full` if unset.
    #[default]
    Default,
    /// `fsync` on every commit (survives power loss).
    Full,
    /// Hand commits to the OS buffer cache without waiting for `fsync` (survives process crash).
    Normal,
}

impl SyncMode {
    pub(crate) fn to_raw(self) -> u8 {
        match self {
            Self::Default => ffi::LATTICE_SYNC_MODE_DEFAULT,
            Self::Full => ffi::LATTICE_SYNC_MODE_FULL,
            Self::Normal => ffi::LATTICE_SYNC_MODE_NORMAL,
        }
    }
}

/// macOS `F_FULLFSYNC` drive cache flush policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FullFsync {
    #[default]
    Default,
    Off,
    On,
}

impl FullFsync {
    pub(crate) fn to_raw(self) -> u8 {
        match self {
            Self::Default => ffi::LATTICE_FULL_FSYNC_DEFAULT,
            Self::Off => ffi::LATTICE_FULL_FSYNC_OFF,
            Self::On => ffi::LATTICE_FULL_FSYNC_ON,
        }
    }
}

/// Distance metric used by a vector HNSW index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorMetric {
    #[default]
    Default,
    Cosine,
    Euclidean,
    DotProduct,
}

impl VectorMetric {
    pub(crate) fn to_raw(self) -> u8 {
        match self {
            Self::Default => ffi::LATTICE_VECTOR_METRIC_DEFAULT,
            Self::Cosine => ffi::LATTICE_VECTOR_METRIC_COSINE,
            Self::Euclidean => ffi::LATTICE_VECTOR_METRIC_EUCLIDEAN,
            Self::DotProduct => ffi::LATTICE_VECTOR_METRIC_DOT_PRODUCT,
        }
    }
}

/// Retention policy for the durable `__lattice_changes` graph changefeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChangefeedRetention {
    #[default]
    Default,
    All,
    Last(u64),
    AgeMs(u64),
    Off,
}

impl ChangefeedRetention {
    pub(crate) fn to_raw(self) -> (u8, u64) {
        match self {
            Self::Default => (ffi::LATTICE_CHANGEFEED_RETENTION_DEFAULT, 0),
            Self::All => (ffi::LATTICE_CHANGEFEED_RETENTION_ALL, 0),
            Self::Last(n) => (ffi::LATTICE_CHANGEFEED_RETENTION_LAST, n),
            Self::AgeMs(ms) => (ffi::LATTICE_CHANGEFEED_RETENTION_AGE, ms),
            Self::Off => (ffi::LATTICE_CHANGEFEED_RETENTION_OFF, 0),
        }
    }
}

/// WAL checkpoint mode for [`Database::checkpoint`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CheckpointMode {
    Passive,
    Full,
    #[default]
    Truncate,
}

impl CheckpointMode {
    pub(crate) fn to_raw(self) -> ffi::lattice_checkpoint_mode {
        match self {
            Self::Passive => ffi::LATTICE_CHECKPOINT_PASSIVE,
            Self::Full => ffi::LATTICE_CHECKPOINT_FULL,
            Self::Truncate => ffi::LATTICE_CHECKPOINT_TRUNCATE,
        }
    }
}

/// Configuration passed to [`Database::open`] and [`Database::deserialize`].
#[derive(Debug, Clone)]
pub struct OpenOptions {
    pub create: bool,
    pub read_only: bool,
    pub cache_size_mb: u32,
    pub page_size: u32,
    pub enable_vector: bool,
    pub vector_dimensions: u16,
    pub enable_wal: bool,
    pub lock: bool,
    pub sync_mode: SyncMode,
    pub full_fsync: FullFsync,
    pub vector_metric: VectorMetric,
    pub vector_m: u16,
    pub vector_ef_construction: u16,
    pub changefeed_retention: ChangefeedRetention,
    pub encryption_key: Option<Vec<u8>>,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            create: false,
            read_only: false,
            cache_size_mb: 100,
            page_size: 4096,
            enable_vector: false,
            vector_dimensions: 128,
            enable_wal: true,
            lock: true,
            sync_mode: SyncMode::Default,
            full_fsync: FullFsync::Default,
            vector_metric: VectorMetric::Default,
            vector_m: 0,
            vector_ef_construction: 0,
            changefeed_retention: ChangefeedRetention::Default,
            encryption_key: None,
        }
    }
}

impl OpenOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Convenience constructor with `create: true`.
    pub fn create() -> Self {
        Self {
            create: true,
            ..Self::default()
        }
    }

    pub fn with_create(mut self, create: bool) -> Self {
        self.create = create;
        self
    }

    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    pub fn cache_size_mb(mut self, mb: u32) -> Self {
        self.cache_size_mb = mb;
        self
    }

    pub fn enable_vectors(mut self, dimensions: u16) -> Self {
        self.enable_vector = true;
        self.vector_dimensions = dimensions;
        self
    }

    pub fn vector_metric(mut self, metric: VectorMetric) -> Self {
        self.vector_metric = metric;
        self
    }

    pub fn enable_wal(mut self, wal: bool) -> Self {
        self.enable_wal = wal;
        self
    }

    pub fn lock(mut self, lock: bool) -> Self {
        self.lock = lock;
        self
    }

    pub fn sync_mode(mut self, mode: SyncMode) -> Self {
        self.sync_mode = mode;
        self
    }

    pub fn full_fsync(mut self, mode: FullFsync) -> Self {
        self.full_fsync = mode;
        self
    }

    pub fn changefeed_retention(mut self, retention: ChangefeedRetention) -> Self {
        self.changefeed_retention = retention;
        self
    }

    /// Encrypt the database vault at rest using XChaCha20-Poly1305 AEAD.
    pub fn encryption_key(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.encryption_key = Some(key.into());
        self
    }

    pub(crate) fn to_ffi(&self) -> ffi::lattice_open_options_v5 {
        let (cf_mode, cf_val) = self.changefeed_retention.to_raw();
        ffi::lattice_open_options_v5 {
            struct_size: core::mem::size_of::<ffi::lattice_open_options_v5>(),
            create: self.create,
            read_only: self.read_only,
            cache_size_mb: self.cache_size_mb,
            page_size: self.page_size,
            enable_vector: self.enable_vector,
            vector_dimensions: self.vector_dimensions,
            enable_wal: self.enable_wal,
            enable_adjacency_cache: false,
            lock: self.lock,
            sync_mode: self.sync_mode.to_raw(),
            full_fsync: self.full_fsync.to_raw(),
            vector_metric: self.vector_metric.to_raw(),
            vector_m: self.vector_m,
            vector_ef_construction: self.vector_ef_construction,
            changefeed_retention: cf_mode,
            changefeed_retention_value: cf_val,
        }
    }
}

/// Materialized Cypher query result set.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<BTreeMap<String, Value>>,
}

impl QueryResult {
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

/// Conversion trait allowing ergonomic parameter passing to [`Database::query`]
/// and [`Transaction::query`] (`()`, `params! { ... }`, slices, or maps).
pub trait IntoParams {
    fn into_params(self) -> Vec<(String, Value)>;
}

impl IntoParams for () {
    fn into_params(self) -> Vec<(String, Value)> {
        Vec::new()
    }
}

impl<P: IntoParams> IntoParams for Option<P> {
    fn into_params(self) -> Vec<(String, Value)> {
        match self {
            Some(p) => p.into_params(),
            None => Vec::new(),
        }
    }
}

impl IntoParams for &[(&str, Value)] {
    fn into_params(self) -> Vec<(String, Value)> {
        self.iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect()
    }
}

impl<const N: usize> IntoParams for [(&str, Value); N] {
    fn into_params(self) -> Vec<(String, Value)> {
        self.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()
    }
}

impl<const N: usize> IntoParams for &[(&str, Value); N] {
    fn into_params(self) -> Vec<(String, Value)> {
        self.iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect()
    }
}

impl IntoParams for Vec<(&str, Value)> {
    fn into_params(self) -> Vec<(String, Value)> {
        self.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()
    }
}

impl IntoParams for Vec<(String, Value)> {
    fn into_params(self) -> Vec<(String, Value)> {
        self
    }
}

impl IntoParams for &BTreeMap<String, Value> {
    fn into_params(self) -> Vec<(String, Value)> {
        self.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }
}

impl IntoParams for BTreeMap<String, Value> {
    fn into_params(self) -> Vec<(String, Value)> {
        self.into_iter().collect()
    }
}

impl IntoParams for &BTreeMap<&str, Value> {
    fn into_params(self) -> Vec<(String, Value)> {
        self.iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect()
    }
}

impl IntoParams for BTreeMap<&str, Value> {
    fn into_params(self) -> Vec<(String, Value)> {
        self.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()
    }
}

impl IntoParams for &HashMap<String, Value> {
    fn into_params(self) -> Vec<(String, Value)> {
        self.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }
}

impl IntoParams for HashMap<String, Value> {
    fn into_params(self) -> Vec<(String, Value)> {
        self.into_iter().collect()
    }
}

/// Vector ANN search match (`node_id` and distance, smallest first).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VectorMatch {
    pub node_id: NodeId,
    pub distance: f32,
}

/// Type alias for [`VectorMatch`].
pub type VectorHit = VectorMatch;

/// BM25 full-text search match (`node_id` and relevance score, highest first).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FtsMatch {
    pub node_id: NodeId,
    pub score: f32,
}

/// Type alias for [`FtsMatch`].
pub type FtsHit = FtsMatch;

/// Options for one-call hybrid BM25 + HNSW + RRF + Personalized PageRank GraphRAG retrieval.
#[derive(Debug, Clone)]
pub struct ContextOptions {
    pub query: Option<String>,
    pub fts_label: Option<String>,
    pub fts_property: Option<String>,
    pub query_vector: Option<Vec<f32>>,
    pub vector_label: Option<String>,
    pub vector_property: Option<String>,
    pub seeds: Vec<NodeId>,
    pub damping: f64,
    pub epsilon: f64,
    pub max_hops: u16,
    pub max_nodes: u32,
    pub max_tokens: u32,
    pub penalize_hubs: bool,
    pub use_hash_embed: bool,
    pub active_only: bool,
    pub as_of_ms: Option<i64>,
    pub recency_half_life_ms: u64,
    pub reference_time_ms: Option<i64>,
    pub recency_property: Option<String>,
    pub importance_property: Option<String>,
    pub importance_weight: f64,
    pub use_local_embed: bool,
    pub embed_model: Option<String>,
    pub use_local_rerank: bool,
    pub rerank_model: Option<String>,
    pub rerank_property: Option<String>,
    pub window_start_ms: Option<i64>,
    pub window_end_ms: Option<i64>,
    pub window_strict: bool,
    pub filter_property: Option<String>,
    pub filter_value: Option<Value>,
}

impl Default for ContextOptions {
    fn default() -> Self {
        Self {
            query: None,
            fts_label: None,
            fts_property: None,
            query_vector: None,
            vector_label: None,
            vector_property: None,
            seeds: Vec::new(),
            damping: 0.85,
            epsilon: 1e-4,
            max_hops: 2,
            max_nodes: 25,
            max_tokens: 2000,
            penalize_hubs: true,
            use_hash_embed: false,
            active_only: false,
            as_of_ms: None,
            recency_half_life_ms: 0,
            reference_time_ms: None,
            recency_property: None,
            importance_property: None,
            importance_weight: 0.0,
            use_local_embed: false,
            embed_model: None,
            use_local_rerank: false,
            rerank_model: None,
            rerank_property: None,
            window_start_ms: None,
            window_end_ms: None,
            window_strict: false,
            filter_property: None,
            filter_value: None,
        }
    }
}

impl ContextOptions {
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: Some(query.into()),
            ..Self::default()
        }
    }

    pub fn fts_index(mut self, label: impl Into<String>, property: impl Into<String>) -> Self {
        self.fts_label = Some(label.into());
        self.fts_property = Some(property.into());
        self
    }

    pub fn vector_index(mut self, label: impl Into<String>, property: impl Into<String>) -> Self {
        self.vector_label = Some(label.into());
        self.vector_property = Some(property.into());
        self
    }

    pub fn query_vector(mut self, vector: Vec<f32>) -> Self {
        self.query_vector = Some(vector);
        self
    }

    pub fn seeds(mut self, seeds: Vec<NodeId>) -> Self {
        self.seeds = seeds;
        self
    }

    pub fn max_hops(mut self, max_hops: u16) -> Self {
        self.max_hops = max_hops;
        self
    }

    pub fn max_nodes(mut self, max_nodes: u32) -> Self {
        self.max_nodes = max_nodes;
        self
    }

    pub fn max_tokens(mut self, max_tokens: u32) -> Self {
        self.max_tokens = max_tokens;
        self
    }

    pub fn use_hash_embed(mut self, enabled: bool) -> Self {
        self.use_hash_embed = enabled;
        self
    }

    pub fn as_of_ms(mut self, ts_ms: i64) -> Self {
        self.as_of_ms = Some(ts_ms);
        self
    }

    pub fn active_only(mut self, active_only: bool) -> Self {
        self.active_only = active_only;
        self
    }

    pub fn local_embed(mut self, model: Option<String>) -> Self {
        self.use_local_embed = true;
        self.embed_model = model;
        self
    }

    pub fn local_rerank(mut self, model: Option<String>, property: Option<String>) -> Self {
        self.use_local_rerank = true;
        self.rerank_model = model;
        self.rerank_property = property;
        self
    }

    pub fn window_start_ms(mut self, ts_ms: i64) -> Self {
        self.window_start_ms = Some(ts_ms);
        self
    }

    pub fn window_end_ms(mut self, ts_ms: i64) -> Self {
        self.window_end_ms = Some(ts_ms);
        self
    }

    pub fn window_strict(mut self, strict: bool) -> Self {
        self.window_strict = strict;
        self
    }

    pub fn filter(mut self, property: impl Into<String>, value: impl Into<Value>) -> Self {
        self.filter_property = Some(property.into());
        self.filter_value = Some(value.into());
        self
    }
}

/// Ranked node inside a [`ContextResult`] subgraph.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextNode {
    pub node_id: NodeId,
    pub score: f64,
    pub hop: u16,
    pub is_seed: bool,
}

/// Induced edge inside a [`ContextResult`] subgraph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextEdge {
    pub edge_id: EdgeId,
    pub source: NodeId,
    pub target: NodeId,
    pub edge_type: String,
}

/// Token-budgeted GraphRAG context subgraph and formatted prompt text.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextResult {
    pub nodes: Vec<ContextNode>,
    pub edges: Vec<ContextEdge>,
    pub text: String,
    pub json: String,
    pub estimated_tokens: u32,
    pub truncated: bool,
}

/// Options for incremental directory / codebase / Markdown vault indexing.
#[derive(Debug, Clone)]
pub struct IndexOptions {
    pub max_file_bytes: usize,
    pub chunk_max_chars: usize,
    pub prune_deleted: bool,
    pub respect_gitignore: bool,
    pub use_hash_embed: bool,
    pub hash_embed_dims: u16,
    pub use_local_embed: bool,
    pub embed_model: Option<String>,
}

impl Default for IndexOptions {
    fn default() -> Self {
        Self {
            max_file_bytes: 0,
            chunk_max_chars: 0,
            prune_deleted: true,
            respect_gitignore: true,
            use_hash_embed: false,
            hash_embed_dims: 0,
            use_local_embed: false,
            embed_model: None,
        }
    }
}

impl IndexOptions {
    pub fn with_hash_embed(dims: u16) -> Self {
        Self {
            use_hash_embed: true,
            hash_embed_dims: dims,
            ..Self::default()
        }
    }
}

/// Summary statistics returned by [`Database::index_directory`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexStats {
    pub files_scanned: u64,
    pub files_added: u64,
    pub files_updated: u64,
    pub files_unchanged: u64,
    pub files_deleted: u64,
    pub files_skipped: u64,
    pub sections_created: u64,
    pub symbols_created: u64,
    pub links_created: u64,
    pub embeddings_computed: u64,
    pub duration_ns: u64,
}

/// Options for incremental multi-level Leiden community hierarchy materialization
/// ([`Database::refresh_hierarchy`]).
#[derive(Debug, Clone)]
pub struct HierarchyOptions {
    /// Number of hierarchy levels to build (`1..=4`; `0` uses engine default `2`).
    pub levels: u8,
    /// Base Leiden resolution at level 0 (`0.0` uses engine default `1.0`).
    pub base_resolution: f64,
    /// Resolution scaling factor per macro level (`0.0` uses engine default `0.35`).
    pub resolution_scale: f64,
    /// Restrict clustering to a single node label (`None` = all non-`Community` labels).
    pub label: Option<String>,
    /// Restrict clustering to a single relationship type (`None` = all relationship types).
    pub relationship_type: Option<String>,
    /// Maximum top entities included in auto-generated extractive summaries (`0` = default `8`).
    pub summary_max_entities: u32,
    /// Skip unchanged communities via `__lattice_changes` (`true` by default).
    pub incremental: bool,
}

impl Default for HierarchyOptions {
    fn default() -> Self {
        Self {
            levels: 0,
            base_resolution: 0.0,
            resolution_scale: 0.0,
            label: None,
            relationship_type: None,
            summary_max_entities: 0,
            incremental: true,
        }
    }
}

impl HierarchyOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn levels(mut self, levels: u8) -> Self {
        self.levels = levels;
        self
    }

    pub fn base_resolution(mut self, base_resolution: f64) -> Self {
        self.base_resolution = base_resolution;
        self
    }

    pub fn resolution_scale(mut self, resolution_scale: f64) -> Self {
        self.resolution_scale = resolution_scale;
        self
    }

    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    pub fn relationship_type(mut self, relationship_type: impl Into<String>) -> Self {
        self.relationship_type = Some(relationship_type.into());
        self
    }

    pub fn summary_max_entities(mut self, max_entities: u32) -> Self {
        self.summary_max_entities = max_entities;
        self
    }

    pub fn incremental(mut self, incremental: bool) -> Self {
        self.incremental = incremental;
        self
    }
}

/// Summary statistics returned by [`Database::refresh_hierarchy`].
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct HierarchyStats {
    pub levels_built: u32,
    pub communities_created: u32,
    pub communities_updated: u32,
    pub communities_unchanged: u32,
    pub communities_removed: u32,
    pub modularity: f64,
}

/// Metadata, block counts, compression savings, and CRC32C checksums inspected from an
/// `LSD1` binary snapshot delta ([`Database::snapshot_inspect_delta`]).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct SnapshotDeltaInfo {
    pub is_encrypted: bool,
    pub is_bootstrap: bool,
    pub header_size: u32,
    pub block_size: u32,
    pub base_blocks: u32,
    pub target_blocks: u32,
    pub changed_blocks: u32,
    pub unchanged_blocks: u32,
    pub db_id: [u8; 16],
    pub delta_bytes: u64,
    pub target_file_bytes: u64,
    pub expected_target_crc32c: u32,
    pub delta_crc32c: u32,
    pub savings_ratio: f64,
}

/// Summary statistics returned by [`Database::merge_fork`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergeStats {
    pub nodes_added: u64,
    pub nodes_modified: u64,
    pub nodes_deleted: u64,
    pub edges_added: u64,
    pub edges_modified: u64,
    pub edges_deleted: u64,
}

/// Summary statistics returned by [`Database::backup`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackupStats {
    pub bytes_copied: u64,
    pub pages_copied: u32,
    pub pages_flushed: u32,
    pub duration_ns: u64,
}

/// Summary statistics returned by [`Database::blobs_gc`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BlobsGcStats {
    pub chunks_compacted: u64,
    pub bytes_reclaimed: u64,
}

/// Summary statistics returned by [`Database::checkpoint`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointStats {
    pub pages_flushed: u32,
    pub duration_ns: u64,
    pub checkpoint_lsn: u64,
    pub wal_truncated: bool,
}

/// Thread-safe handle to an embedded LatticeDB database (`Send + Sync`).
///
/// Parallel read operations (`db.query`, `db.retrieve_context`, `db.fts_search`,
/// `db.vector_search`) execute concurrently across threads via LatticeDB's
/// native shared `RwLock`, while mutations serialize cleanly under ACID transactions.
pub struct Database {
    raw: *mut ffi::lattice_database,
}

// Safety: `c_api.zig` guards every `DatabaseHandle` with atomic pin reference
// counts (`handle_registry_mutex`), a writer-preferring `DbRwLock` (`lockShared`
// for concurrent readers, `lock` for writers/DDL), and a thread-safe allocator.
unsafe impl Send for Database {}
unsafe impl Sync for Database {}

/// Tokenization, Porter stemming, identifier splitting, and 3-byte trigram options
/// for a declared full-text search index.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct FtsIndexOptions {
    /// Enable Porter stemming (default: `true`).
    pub stemming: bool,
    /// Split `snake_case`, `camelCase`, `ACRONYMWord`, and multi-letter/digit tokens (default: `true`).
    pub split_identifiers: bool,
    /// Index 3-byte positionless substring trigrams + plain-term fallback (default: `false`).
    pub trigrams: bool,
    /// Filter common English stop words (default: `true`).
    pub stop_words: bool,
    /// Fold Latin accents, e.g. `café` -> `cafe` (default: `true`).
    pub remove_accents: bool,
}

impl Default for FtsIndexOptions {
    fn default() -> Self {
        Self {
            stemming: true,
            split_identifiers: true,
            trigrams: false,
            stop_words: true,
            remove_accents: true,
        }
    }
}

impl FtsIndexOptions {
    /// Default prose/code tokenization (Porter stemming + identifier sub-tokens).
    pub fn new() -> Self {
        Self::default()
    }

    /// Code-search preset enabling 3-byte substring trigrams alongside identifier sub-tokens and stemming.
    pub fn code() -> Self {
        Self {
            trigrams: true,
            ..Self::default()
        }
    }

    pub fn stemming(mut self, enabled: bool) -> Self {
        self.stemming = enabled;
        self
    }

    pub fn split_identifiers(mut self, enabled: bool) -> Self {
        self.split_identifiers = enabled;
        self
    }

    pub fn trigrams(mut self, enabled: bool) -> Self {
        self.trigrams = enabled;
        self
    }

    pub fn stop_words(mut self, enabled: bool) -> Self {
        self.stop_words = enabled;
        self
    }

    pub fn remove_accents(mut self, enabled: bool) -> Self {
        self.remove_accents = enabled;
        self
    }

    fn to_ffi(self) -> ffi::lattice_fts_index_options {
        ffi::lattice_fts_index_options {
            use_stemming: self.stemming,
            split_identifiers: self.split_identifiers,
            trigrams: self.trigrams,
            remove_stop_words: self.stop_words,
            remove_accents: self.remove_accents,
        }
    }
}

impl Database {
    /// Open or create a file-backed LatticeDB database (or `":memory:"`).
    ///
    /// If `options.encryption_key` is `Some(key)` — or `None` while the
    /// `LATTICE_ENCRYPTION_KEY` environment variable is set to a non-empty value
    /// and `path != ":memory:"` — opens or creates an XChaCha20-Poly1305
    /// encrypted-at-rest vault via `lattice_open_encrypted`.
    pub fn open(path: impl AsRef<Path>, options: OpenOptions) -> Result<Self> {
        let path_str = path
            .as_ref()
            .to_str()
            .ok_or_else(|| LatticeError::invalid_arg("database path must be valid UTF-8"))?;
        let path_c = CString::new(path_str)
            .map_err(|_| LatticeError::invalid_arg("database path contains interior NUL byte"))?;
        let c_opts = options.to_ffi();
        let resolved_key: Option<Vec<u8>> = match options.encryption_key {
            Some(key) => Some(key),
            None if path_str != ":memory:" => std::env::var("LATTICE_ENCRYPTION_KEY")
                .ok()
                .filter(|v| !v.is_empty())
                .map(String::into_bytes),
            None => None,
        };

        let mut db_ptr: *mut ffi::lattice_database = core::ptr::null_mut();
        let rc = if let Some(ref key) = resolved_key {
            let key_ptr = if key.is_empty() {
                core::ptr::null()
            } else {
                key.as_ptr()
            };
            unsafe {
                ffi::lattice_open_encrypted(
                    path_c.as_ptr(),
                    key_ptr,
                    key.len(),
                    &c_opts,
                    &mut db_ptr,
                )
            }
        } else {
            unsafe { ffi::lattice_open_v5(path_c.as_ptr(), &c_opts, &mut db_ptr) }
        };
        check(rc)?;
        Ok(Self { raw: db_ptr })
    }

    /// Open a transient in-memory database with default options.
    pub fn in_memory() -> Result<Self> {
        Self::in_memory_with(OpenOptions::create())
    }

    /// Open a transient in-memory database with custom [`OpenOptions`] (e.g. vector dimensions).
    pub fn in_memory_with(mut options: OpenOptions) -> Result<Self> {
        options.create = true;
        Self::open(":memory:", options)
    }

    /// explicitly close the database and check for any flush/checkpoint I/O error.
    pub fn close(mut self) -> Result<()> {
        if self.raw.is_null() {
            return Ok(());
        }
        let ptr = self.raw;
        self.raw = core::ptr::null_mut();
        let rc = unsafe { ffi::lattice_close(ptr) };
        check(rc)
    }

    /// Begin an explicit RAII read-only transaction.
    pub fn begin_read(&self) -> Result<Transaction<'_>> {
        Transaction::begin(self.raw, true)
    }

    /// Begin an explicit RAII read-write transaction (rolls back on drop unless committed).
    pub fn begin_write(&self) -> Result<Transaction<'_>> {
        Transaction::begin(self.raw, false)
    }

    /// Run a closure inside a read-only snapshot transaction.
    pub fn read<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<T>,
    {
        let mut tx = Transaction::begin(self.raw, true)?;
        let out = f(&mut tx)?;
        tx.rollback()?;
        Ok(out)
    }

    /// Run a closure inside an ACID read-write transaction.
    ///
    /// Automatically commits when `f` returns `Ok(val)`, and automatically rolls
    /// back via RAII `Drop` if `f` returns `Err(...)` or panics.
    pub fn write<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<T>,
    {
        let mut tx = Transaction::begin(self.raw, false)?;
        let out = f(&mut tx)?;
        tx.commit_inner()?;
        Ok(out)
    }

    /// Declare an equality/range B+Tree index on `(label, property)`.
    pub fn create_node_property_index(&self, label: &str, property: &str) -> Result<()> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let rc =
            unsafe { ffi::lattice_node_property_index_create(self.raw, lc.as_ptr(), pc.as_ptr()) };
        check(rc)
    }

    /// Drop a declared node property index.
    pub fn drop_node_property_index(&self, label: &str, property: &str) -> Result<()> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let rc =
            unsafe { ffi::lattice_node_property_index_drop(self.raw, lc.as_ptr(), pc.as_ptr()) };
        check(rc)
    }

    /// Declare a BM25 full-text index over `(label, property)`.
    pub fn create_node_fts_index(&self, label: &str, property: &str) -> Result<()> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let rc = unsafe { ffi::lattice_node_fts_index_create(self.raw, lc.as_ptr(), pc.as_ptr()) };
        check(rc)
    }

    /// Declare a BM25 full-text index over `(label, property)` with explicit [`FtsIndexOptions`].
    pub fn create_node_fts_index_with_options(
        &self,
        label: &str,
        property: &str,
        options: &FtsIndexOptions,
    ) -> Result<()> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let c_opts = options.to_ffi();
        let rc = unsafe {
            ffi::lattice_node_fts_index_create_with_options(
                self.raw,
                lc.as_ptr(),
                pc.as_ptr(),
                &c_opts,
            )
        };
        check(rc)
    }

    /// Drop a declared BM25 full-text index.
    pub fn drop_node_fts_index(&self, label: &str, property: &str) -> Result<()> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let rc = unsafe { ffi::lattice_node_fts_index_drop(self.raw, lc.as_ptr(), pc.as_ptr()) };
        check(rc)
    }

    /// Check whether a BM25 full-text index is declared for `(label, property)`.
    pub fn has_node_fts_index(&self, label: &str, property: &str) -> Result<bool> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let mut exists = false;
        let rc = unsafe {
            ffi::lattice_node_fts_index_exists(self.raw, lc.as_ptr(), pc.as_ptr(), &mut exists)
        };
        check(rc)?;
        Ok(exists)
    }

    /// Declare a BM25 full-text index over relationship `(edge_type, property)`.
    pub fn create_edge_fts_index(&self, edge_type: &str, property: &str) -> Result<()> {
        let ec = to_cstring(edge_type, "edge_type")?;
        let pc = to_cstring(property, "property")?;
        let rc = unsafe { ffi::lattice_edge_fts_index_create(self.raw, ec.as_ptr(), pc.as_ptr()) };
        check(rc)
    }

    /// Declare a BM25 full-text index over relationship `(edge_type, property)` with explicit [`FtsIndexOptions`].
    pub fn create_edge_fts_index_with_options(
        &self,
        edge_type: &str,
        property: &str,
        options: &FtsIndexOptions,
    ) -> Result<()> {
        let ec = to_cstring(edge_type, "edge_type")?;
        let pc = to_cstring(property, "property")?;
        let c_opts = options.to_ffi();
        let rc = unsafe {
            ffi::lattice_edge_fts_index_create_with_options(
                self.raw,
                ec.as_ptr(),
                pc.as_ptr(),
                &c_opts,
            )
        };
        check(rc)
    }

    /// Drop a declared relationship BM25 full-text index.
    pub fn drop_edge_fts_index(&self, edge_type: &str, property: &str) -> Result<()> {
        let ec = to_cstring(edge_type, "edge_type")?;
        let pc = to_cstring(property, "property")?;
        let rc = unsafe { ffi::lattice_edge_fts_index_drop(self.raw, ec.as_ptr(), pc.as_ptr()) };
        check(rc)
    }

    /// Check whether a BM25 full-text index is declared for relationship `(edge_type, property)`.
    pub fn has_edge_fts_index(&self, edge_type: &str, property: &str) -> Result<bool> {
        let ec = to_cstring(edge_type, "edge_type")?;
        let pc = to_cstring(property, "property")?;
        let mut exists = false;
        let rc = unsafe {
            ffi::lattice_edge_fts_index_exists(self.raw, ec.as_ptr(), pc.as_ptr(), &mut exists)
        };
        check(rc)?;
        Ok(exists)
    }

    /// Declare a scoped two-tier `VSQ8` + `f32` HNSW vector index on `(label, property)`.
    ///
    /// Pass `0` for `m` or `ef_construction` to use LatticeDB defaults (`m = 16`,
    /// `ef_construction = 200`).
    pub fn create_node_vector_index(
        &self,
        label: &str,
        property: &str,
        dimensions: u16,
        metric: VectorMetric,
        m: u16,
        ef_construction: u16,
    ) -> Result<()> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let rc = unsafe {
            ffi::lattice_node_vector_index_create(
                self.raw,
                lc.as_ptr(),
                pc.as_ptr(),
                dimensions,
                metric.to_raw(),
                m,
                ef_construction,
            )
        };
        check(rc)
    }

    /// Drop a declared scoped vector index.
    pub fn drop_node_vector_index(&self, label: &str, property: &str) -> Result<()> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let rc = unsafe { ffi::lattice_node_vector_index_drop(self.raw, lc.as_ptr(), pc.as_ptr()) };
        check(rc)
    }

    /// Check whether a scoped vector index is declared on `(label, property)`.
    pub fn has_node_vector_index(&self, label: &str, property: &str) -> Result<bool> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let mut exists = false;
        let rc = unsafe {
            ffi::lattice_node_vector_index_exists(self.raw, lc.as_ptr(), pc.as_ptr(), &mut exists)
        };
        check(rc)?;
        Ok(exists)
    }

    /// Search the global HNSW vector index for the `k` nearest neighbors (`ef_search = 0` uses default 64).
    pub fn vector_search(
        &self,
        vector: &[f32],
        k: u32,
        ef_search: u16,
    ) -> Result<Vec<VectorMatch>> {
        if vector.is_empty() {
            return Err(LatticeError::invalid_arg("query vector must not be empty"));
        }
        let mut res_ptr: *mut ffi::lattice_vector_result = core::ptr::null_mut();
        let rc = unsafe {
            ffi::lattice_vector_search(
                self.raw,
                vector.as_ptr(),
                vector.len() as u32,
                k,
                ef_search,
                &mut res_ptr,
            )
        };
        check(rc)?;
        collect_vector_results(res_ptr)
    }

    /// Search a scoped `(label, property)` HNSW vector index.
    pub fn vector_search_index(
        &self,
        label: &str,
        property: &str,
        vector: &[f32],
        k: u32,
        ef_search: u16,
    ) -> Result<Vec<VectorMatch>> {
        if vector.is_empty() {
            return Err(LatticeError::invalid_arg("query vector must not be empty"));
        }
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let mut res_ptr: *mut ffi::lattice_vector_result = core::ptr::null_mut();
        let rc = unsafe {
            ffi::lattice_vector_search_index(
                self.raw,
                lc.as_ptr(),
                pc.as_ptr(),
                vector.as_ptr(),
                vector.len() as u32,
                k,
                ef_search,
                &mut res_ptr,
            )
        };
        check(rc)?;
        collect_vector_results(res_ptr)
    }

    /// Pre-filtered HNSW vector similarity search pushing `filter_property == filter_value`
    /// directly into the index search (`label: None, vector_property: None` searches the global
    /// vector index).
    #[allow(clippy::too_many_arguments)]
    pub fn vector_search_filtered(
        &self,
        label: Option<&str>,
        vector_property: Option<&str>,
        query_vector: &[f32],
        k: u32,
        ef_search: u16,
        filter_property: &str,
        filter_value: impl Into<Value>,
    ) -> Result<Vec<VectorHit>> {
        if query_vector.is_empty() {
            return Err(LatticeError::invalid_arg("query vector must not be empty"));
        }
        let label_c = match label {
            Some(s) => Some(to_cstring(s, "label")?),
            None => None,
        };
        let vprop_c = match vector_property {
            Some(s) => Some(to_cstring(s, "vector_property")?),
            None => None,
        };
        let fprop_c = to_cstring(filter_property, "filter_property")?;
        let owned_val = filter_value.into();
        let mut arena = ValueArena::new();
        let c_val = arena.encode(&owned_val);

        let mut res_ptr: *mut ffi::lattice_vector_result = core::ptr::null_mut();
        let rc = unsafe {
            ffi::lattice_vector_search_filtered(
                self.raw,
                label_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr()),
                vprop_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr()),
                query_vector.as_ptr(),
                query_vector.len() as u32,
                k,
                ef_search,
                fprop_c.as_ptr(),
                &c_val,
                &mut res_ptr,
            )
        };
        drop(arena);
        drop(owned_val);
        check(rc)?;
        collect_vector_results(res_ptr)
    }

    /// Run a BM25 full-text search against a declared `(label, property)` index.
    pub fn fts_search(
        &self,
        label: &str,
        property: &str,
        query: &str,
        limit: u32,
    ) -> Result<Vec<FtsMatch>> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let qptr = if query.is_empty() {
            c"".as_ptr()
        } else {
            query.as_ptr() as *const c_char
        };
        let mut res_ptr: *mut ffi::lattice_fts_result = core::ptr::null_mut();
        let rc = unsafe {
            ffi::lattice_fts_search(
                self.raw,
                lc.as_ptr(),
                pc.as_ptr(),
                qptr,
                query.len(),
                limit,
                &mut res_ptr,
            )
        };
        check(rc)?;
        collect_fts_results(res_ptr)
    }

    /// Pre-filtered BM25 full-text search pushing `filter_property == filter_value`
    /// directly into posting-list Top-K evaluation.
    pub fn fts_search_filtered(
        &self,
        label: &str,
        property: &str,
        query: &str,
        limit: u32,
        filter_property: &str,
        filter_value: impl Into<Value>,
    ) -> Result<Vec<FtsHit>> {
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let qc = to_cstring(query, "query")?;
        let fprop_c = to_cstring(filter_property, "filter_property")?;
        let owned_val = filter_value.into();
        let mut arena = ValueArena::new();
        let c_val = arena.encode(&owned_val);

        let mut res_ptr: *mut ffi::lattice_fts_result = core::ptr::null_mut();
        let rc = unsafe {
            ffi::lattice_fts_search_filtered(
                self.raw,
                lc.as_ptr(),
                pc.as_ptr(),
                qc.as_ptr(),
                limit,
                fprop_c.as_ptr(),
                &c_val,
                &mut res_ptr,
            )
        };
        drop(arena);
        drop(owned_val);
        check(rc)?;
        collect_fts_results(res_ptr)
    }

    /// Execute a Cypher query against the database.
    ///
    /// Read-only queries run concurrently across threads under LatticeDB's shared
    /// `RwLock` and materialize through the single-call packed `LPR1` wire buffer;
    /// mutating queries (`CREATE`, `MERGE`, `SET`, `DELETE`, `REMOVE`) run inside
    /// an atomic read-write transaction.
    pub fn query(&self, cypher: &str, params: impl IntoParams) -> Result<QueryResult> {
        let param_pairs = params.into_params();
        let mut arena = ValueArena::new();
        let mut c_names: Vec<CString> = Vec::with_capacity(param_pairs.len());
        let mut c_params: Vec<ffi::lattice_query_param> = Vec::with_capacity(param_pairs.len());

        for (name, val) in &param_pairs {
            let nc = to_cstring(name, "parameter name")?;
            let name_ptr = nc.as_ptr();
            c_names.push(nc);
            c_params.push(ffi::lattice_query_param {
                name: name_ptr,
                value: arena.encode(val),
            });
        }

        let cypher_ptr = if cypher.is_empty() {
            c"".as_ptr()
        } else {
            cypher.as_ptr() as *const c_char
        };
        let params_ptr = if c_params.is_empty() {
            core::ptr::null()
        } else {
            c_params.as_ptr()
        };

        let mut packed_ptr: *mut ffi::lattice_packed_result = core::ptr::null_mut();
        let rc = unsafe {
            ffi::lattice_database_query_packed(
                self.raw,
                cypher_ptr,
                cypher.len(),
                params_ptr,
                c_params.len(),
                &mut packed_ptr,
            )
        };
        drop(c_params);
        drop(c_names);
        drop(arena);

        struct PackedGuard(*mut ffi::lattice_packed_result);
        impl Drop for PackedGuard {
            fn drop(&mut self) {
                if !self.0.is_null() {
                    unsafe { ffi::lattice_packed_result_free(self.0) };
                }
            }
        }
        let guard = PackedGuard(packed_ptr);

        if rc != ffi::LATTICE_OK {
            let err = unsafe { LatticeError::from_packed_result(rc, guard.0) };
            return Err(err);
        }

        let mut data_ptr: *const u8 = core::ptr::null();
        let mut data_len: usize = 0;
        let drc = unsafe { ffi::lattice_packed_result_data(guard.0, &mut data_ptr, &mut data_len) };
        check(drc)?;
        let bytes = if data_ptr.is_null() || data_len == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(data_ptr, data_len) }
        };
        let (columns, rows) = decode_lpr1(bytes)?;
        Ok(QueryResult { columns, rows })
    }

    /// One-call hybrid BM25 + HNSW Vector + RRF + Personalized PageRank budgeted GraphRAG retrieval.
    pub fn retrieve_context(&self, options: &ContextOptions) -> Result<ContextResult> {
        let mut raw_res: *mut ffi::lattice_context_result = core::ptr::null_mut();
        with_context_options_v4(options, |c_opts| {
            let rc = unsafe { ffi::lattice_retrieve_context_v4(self.raw, c_opts, &mut raw_res) };
            check(rc)
        })?;
        build_context_result(raw_res)
    }

    /// Incrementally index a directory, codebase, or Markdown vault into the graph.
    pub fn index_directory(
        &self,
        path: impl AsRef<Path>,
        options: &IndexOptions,
    ) -> Result<IndexStats> {
        let path_str = path
            .as_ref()
            .to_str()
            .ok_or_else(|| LatticeError::invalid_arg("directory path must be valid UTF-8"))?;
        let dir_c = to_cstring(path_str, "directory path")?;
        let model_c = match &options.embed_model {
            Some(m) => Some(to_cstring(m, "embed_model")?),
            None => None,
        };
        let c_opts = ffi::lattice_index_options {
            struct_size: core::mem::size_of::<ffi::lattice_index_options>(),
            max_file_bytes: options.max_file_bytes,
            chunk_max_chars: options.chunk_max_chars,
            embed_model: model_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr()),
            hash_embed_dims: options.hash_embed_dims,
            disable_prune_deleted: !options.prune_deleted,
            disable_gitignore: !options.respect_gitignore,
            use_hash_embed: options.use_hash_embed,
            use_local_embed: options.use_local_embed || options.embed_model.is_some(),
        };
        let mut raw_stats = ffi::lattice_index_stats::default();
        let rc = unsafe {
            ffi::lattice_index_directory(self.raw, dir_c.as_ptr(), &c_opts, &mut raw_stats)
        };
        check(rc)?;
        Ok(IndexStats {
            files_scanned: raw_stats.files_scanned,
            files_added: raw_stats.files_added,
            files_updated: raw_stats.files_updated,
            files_unchanged: raw_stats.files_unchanged,
            files_deleted: raw_stats.files_deleted,
            files_skipped: raw_stats.files_skipped,
            sections_created: raw_stats.sections_created,
            symbols_created: raw_stats.symbols_created,
            links_created: raw_stats.links_created,
            embeddings_computed: raw_stats.embeddings_computed,
            duration_ns: raw_stats.duration_ns,
        })
    }

    /// Materialize or incrementally refresh the multi-level Leiden `:Community` hierarchy
    /// for Global GraphRAG.
    ///
    /// Unchanged communities preserve custom summaries and `dirty = false`;
    /// [`Database::retrieve_context`] automatically blends Global `:Community` themes with
    /// Local Personalized PageRank neighborhoods.
    pub fn refresh_hierarchy(
        &self,
        options: impl Borrow<HierarchyOptions>,
    ) -> Result<HierarchyStats> {
        let opts = options.borrow();
        let label_c = match &opts.label {
            Some(s) => Some(to_cstring(s, "label")?),
            None => None,
        };
        let rel_c = match &opts.relationship_type {
            Some(s) => Some(to_cstring(s, "relationship_type")?),
            None => None,
        };
        let c_opts = ffi::lattice_hierarchy_options {
            struct_size: core::mem::size_of::<ffi::lattice_hierarchy_options>(),
            levels: opts.levels,
            base_resolution: opts.base_resolution,
            resolution_scale: opts.resolution_scale,
            label: label_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr()),
            relationship_type: rel_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr()),
            summary_max_entities: opts.summary_max_entities,
            disable_incremental: !opts.incremental,
        };
        let mut raw_stats = ffi::lattice_hierarchy_stats::default();
        let rc = unsafe { ffi::lattice_refresh_hierarchy(self.raw, &c_opts, &mut raw_stats) };
        check(rc)?;
        Ok(HierarchyStats {
            levels_built: raw_stats.levels_built,
            communities_created: raw_stats.communities_created,
            communities_updated: raw_stats.communities_updated,
            communities_unchanged: raw_stats.communities_unchanged,
            communities_removed: raw_stats.communities_removed,
            modularity: raw_stats.modularity,
        })
    }

    /// Attach a custom (e.g. LLM-generated) thematic summary to a `:Community` node,
    /// clearing `dirty = false` and stamping `summarized_at`.
    pub fn set_community_summary(&self, community_node_id: NodeId, summary: &str) -> Result<()> {
        let summary_ptr = if summary.is_empty() {
            c"".as_ptr()
        } else {
            summary.as_ptr() as *const c_char
        };
        let rc = unsafe {
            ffi::lattice_set_community_summary(
                self.raw,
                community_node_id,
                summary_ptr,
                summary.len(),
            )
        };
        check(rc)
    }

    /// Create an instant Copy-on-Write writable in-memory fork of this database.
    pub fn fork(&self) -> Result<Self> {
        let mut fork_ptr: *mut ffi::lattice_database = core::ptr::null_mut();
        let rc = unsafe { ffi::lattice_database_fork(self.raw, &mut fork_ptr) };
        check(rc)?;
        Ok(Self { raw: fork_ptr })
    }

    /// Compute a structured JSON delta of `self` (branch) relative to `base`.
    pub fn diff_json(&self, base: &Database) -> Result<String> {
        let mut json_ptr: *mut c_char = core::ptr::null_mut();
        let mut len: usize = 0;
        let rc =
            unsafe { ffi::lattice_database_diff_json(self.raw, base.raw, &mut json_ptr, &mut len) };
        check(rc)?;
        take_owned_string(json_ptr, len)
    }

    /// Atomically merge committed mutations from `fork` into `self`.
    pub fn merge_fork(&self, fork: &Database) -> Result<MergeStats> {
        let mut raw = ffi::lattice_merge_stats::default();
        let rc = unsafe { ffi::lattice_database_merge_fork(self.raw, fork.raw, &mut raw) };
        check(rc)?;
        Ok(MergeStats {
            nodes_added: raw.nodes_added,
            nodes_modified: raw.nodes_modified,
            nodes_deleted: raw.nodes_deleted,
            edges_added: raw.edges_added,
            edges_modified: raw.edges_modified,
            edges_deleted: raw.edges_deleted,
        })
    }

    /// Serialize the entire database (folding pending WAL writes in first) into owned bytes.
    pub fn serialize(&self) -> Result<Vec<u8>> {
        let mut bytes_ptr: *mut u8 = core::ptr::null_mut();
        let mut len: usize = 0;
        let rc = unsafe { ffi::lattice_serialize(self.raw, &mut bytes_ptr, &mut len) };
        check(rc)?;
        Ok(take_owned_bytes(bytes_ptr, len))
    }

    /// Open an independent writable database from bytes produced by [`Database::serialize`].
    pub fn deserialize(bytes: &[u8], options: OpenOptions) -> Result<Self> {
        let c_opts = options.to_ffi();
        let ptr = if bytes.is_empty() {
            core::ptr::NonNull::<u8>::dangling().as_ptr()
        } else {
            bytes.as_ptr()
        };
        let mut db_ptr: *mut ffi::lattice_database = core::ptr::null_mut();
        let rc = unsafe { ffi::lattice_deserialize_v5(ptr, bytes.len(), &c_opts, &mut db_ptr) };
        check(rc)?;
        Ok(Self { raw: db_ptr })
    }

    /// Quiesce committed writes and export the database's `LSM1` page/block manifest.
    ///
    /// Works transparently for both plaintext `.ltdb` databases and `LENC` encrypted-at-rest vaults.
    pub fn snapshot_manifest(&self) -> Result<Vec<u8>> {
        let mut ptr: *mut u8 = core::ptr::null_mut();
        let mut len: usize = 0;
        let rc = unsafe { ffi::lattice_database_snapshot_manifest(self.raw, &mut ptr, &mut len) };
        check(rc)?;
        Ok(take_owned_bytes(ptr, len))
    }

    /// Quiesce committed writes and export a compact `LSD1` binary page delta relative to
    /// `base_manifest` (or a full bootstrap `LSD1` snapshot when `base_manifest` is `None`).
    ///
    /// Preserves zero-knowledge ciphertext block boundaries on `LENC` encrypted databases.
    pub fn snapshot_diff(&self, base_manifest: Option<&[u8]>) -> Result<Vec<u8>> {
        let (base_ptr, base_len) = match base_manifest {
            Some(b) if !b.is_empty() => (b.as_ptr(), b.len()),
            _ => (core::ptr::null(), 0),
        };
        let mut ptr: *mut u8 = core::ptr::null_mut();
        let mut len: usize = 0;
        let rc = unsafe {
            ffi::lattice_database_snapshot_diff(self.raw, base_ptr, base_len, &mut ptr, &mut len)
        };
        check(rc)?;
        Ok(take_owned_bytes(ptr, len))
    }

    /// Compute an `LSM1` page/block manifest directly from serialized `.ltdb` or raw `LENC`
    /// encrypted database bytes (without needing the encryption key).
    pub fn snapshot_manifest_bytes(db_bytes: &[u8]) -> Result<Vec<u8>> {
        let (db_ptr, db_len) = if db_bytes.is_empty() {
            (core::ptr::null(), 0)
        } else {
            (db_bytes.as_ptr(), db_bytes.len())
        };
        let mut ptr: *mut u8 = core::ptr::null_mut();
        let mut len: usize = 0;
        let rc =
            unsafe { ffi::lattice_snapshot_manifest_bytes(db_ptr, db_len, &mut ptr, &mut len) };
        check(rc)?;
        Ok(take_owned_bytes(ptr, len))
    }

    /// Compute an `LSD1` binary page delta between `base_manifest` (or `None` for a bootstrap
    /// snapshot) and `target_bytes` (`.ltdb` or `LENC` ciphertext).
    pub fn snapshot_diff_bytes(
        base_manifest: Option<&[u8]>,
        target_bytes: &[u8],
    ) -> Result<Vec<u8>> {
        let (base_ptr, base_len) = match base_manifest {
            Some(b) if !b.is_empty() => (b.as_ptr(), b.len()),
            _ => (core::ptr::null(), 0),
        };
        let (target_ptr, target_len) = if target_bytes.is_empty() {
            (core::ptr::null(), 0)
        } else {
            (target_bytes.as_ptr(), target_bytes.len())
        };
        let mut ptr: *mut u8 = core::ptr::null_mut();
        let mut len: usize = 0;
        let rc = unsafe {
            ffi::lattice_snapshot_diff_bytes(
                base_ptr, base_len, target_ptr, target_len, &mut ptr, &mut len,
            )
        };
        check(rc)?;
        Ok(take_owned_bytes(ptr, len))
    }

    /// Reconstruct target `.ltdb` or `LENC` encrypted database bytes by applying an `LSD1`
    /// `delta_bytes` patch onto `base_bytes` (`None` for a bootstrap delta), verifying CRC32C.
    pub fn snapshot_apply_bytes(base_bytes: Option<&[u8]>, delta_bytes: &[u8]) -> Result<Vec<u8>> {
        let (base_ptr, base_len) = match base_bytes {
            Some(b) if !b.is_empty() => (b.as_ptr(), b.len()),
            _ => (core::ptr::null(), 0),
        };
        let (delta_ptr, delta_len) = if delta_bytes.is_empty() {
            (core::ptr::null(), 0)
        } else {
            (delta_bytes.as_ptr(), delta_bytes.len())
        };
        let mut ptr: *mut u8 = core::ptr::null_mut();
        let mut len: usize = 0;
        let rc = unsafe {
            ffi::lattice_snapshot_apply_bytes(
                base_ptr, base_len, delta_ptr, delta_len, &mut ptr, &mut len,
            )
        };
        check(rc)?;
        Ok(take_owned_bytes(ptr, len))
    }

    /// Inspect metadata, block counts, compression savings, and CRC32C checksums of an
    /// `LSD1` snapshot delta.
    pub fn snapshot_inspect_delta(delta_bytes: &[u8]) -> Result<SnapshotDeltaInfo> {
        let (delta_ptr, delta_len) = if delta_bytes.is_empty() {
            (core::ptr::null(), 0)
        } else {
            (delta_bytes.as_ptr(), delta_bytes.len())
        };
        let mut raw = ffi::lattice_snapshot_delta_info::default();
        let rc = unsafe { ffi::lattice_snapshot_inspect_delta(delta_ptr, delta_len, &mut raw) };
        check(rc)?;
        Ok(SnapshotDeltaInfo {
            is_encrypted: raw.is_encrypted,
            is_bootstrap: raw.is_bootstrap,
            header_size: raw.header_size,
            block_size: raw.block_size,
            base_blocks: raw.base_blocks,
            target_blocks: raw.target_blocks,
            changed_blocks: raw.changed_blocks,
            unchanged_blocks: raw.unchanged_blocks,
            db_id: raw.db_id,
            delta_bytes: raw.delta_bytes,
            target_file_bytes: raw.target_file_bytes,
            expected_target_crc32c: raw.expected_target_crc32c,
            delta_crc32c: raw.delta_crc32c,
            savings_ratio: raw.savings_ratio,
        })
    }

    /// Create a non-blocking online hot backup at `dest_path`.
    pub fn backup(&self, dest_path: impl AsRef<Path>) -> Result<BackupStats> {
        let dest_str = dest_path
            .as_ref()
            .to_str()
            .ok_or_else(|| LatticeError::invalid_arg("backup path must be valid UTF-8"))?;
        let dest_c = to_cstring(dest_str, "dest_path")?;
        let mut raw = ffi::lattice_backup_stats::default();
        let rc = unsafe { ffi::lattice_database_backup(self.raw, dest_c.as_ptr(), &mut raw) };
        check(rc)?;
        Ok(BackupStats {
            bytes_copied: raw.bytes_copied,
            pages_copied: raw.pages_copied,
            pages_flushed: raw.pages_flushed,
            duration_ns: raw.duration_ns,
        })
    }

    /// Fold WAL frames into the database file now.
    pub fn checkpoint(&self, mode: CheckpointMode) -> Result<CheckpointStats> {
        let mut raw = ffi::lattice_checkpoint_stats::default();
        let rc = unsafe { ffi::lattice_checkpoint(self.raw, mode.to_raw(), &mut raw) };
        check(rc)?;
        Ok(CheckpointStats {
            pages_flushed: raw.pages_flushed,
            duration_ns: raw.duration_ns,
            checkpoint_lsn: raw.checkpoint_lsn,
            wal_truncated: raw.wal_truncated,
        })
    }

    /// Export engine telemetry in structured JSON format.
    pub fn metrics_json(&self) -> Result<String> {
        let mut ptr: *mut c_char = core::ptr::null_mut();
        let mut len: usize = 0;
        let rc = unsafe { ffi::lattice_database_metrics_json(self.raw, &mut ptr, &mut len) };
        check(rc)?;
        take_owned_string(ptr, len)
    }

    /// Export engine telemetry in Prometheus / OpenMetrics text exposition format.
    pub fn metrics_prometheus(&self) -> Result<String> {
        let mut ptr: *mut c_char = core::ptr::null_mut();
        let mut len: usize = 0;
        let rc = unsafe { ffi::lattice_database_metrics_prometheus(self.raw, &mut ptr, &mut len) };
        check(rc)?;
        take_owned_string(ptr, len)
    }

    /// Stream `[slice_offset .. slice_offset + max_len)` within `span` without loading untouched chunks.
    pub fn read_span(&self, span: crate::value::Span, slice_offset: u32, max_len: u32) -> Result<Vec<u8>> {
        let remaining = span.length.saturating_sub(slice_offset);
        let req_len = remaining.min(max_len);
        let mut buf = vec![0u8; (req_len as usize).max(1)];
        let mut bytes_read: usize = 0;
        let mut is_text = false;
        let c_span = ffi::lattice_span {
            blob_id: span.blob_id,
            offset: span.offset,
            length: span.length,
        };
        let rc = unsafe {
            ffi::lattice_span_read(
                self.raw,
                core::ptr::null_mut(),
                c_span,
                slice_offset,
                req_len,
                buf.as_mut_ptr(),
                &mut bytes_read,
                &mut is_text,
            )
        };
        check(rc)?;
        buf.truncate(bytes_read);
        Ok(buf)
    }

    /// Stream a UTF-8 sub-range of `span` without loading untouched chunks.
    pub fn read_span_text(&self, span: crate::value::Span, slice_offset: u32, max_len: u32) -> Result<String> {
        let bytes = self.read_span(span, slice_offset, max_len)?;
        String::from_utf8(bytes)
            .map_err(|e| LatticeError::new(crate::ErrorCode::InvalidArg, format!("span slice is not valid UTF-8: {e}")))
    }

    /// Repack fragmented (<50% live) packed small-blob chunks without rewriting graph records.
    pub fn blobs_gc(&self) -> Result<BlobsGcStats> {
        let mut compacted: u64 = 0;
        let mut reclaimed: u64 = 0;
        let rc = unsafe { ffi::lattice_blobs_gc(self.raw, &mut compacted, &mut reclaimed) };
        check(rc)?;
        Ok(BlobsGcStats {
            chunks_compacted: compacted,
            bytes_reclaimed: reclaimed,
        })
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                let _ = ffi::lattice_close(self.raw);
            }
            self.raw = core::ptr::null_mut();
        }
    }
}

pub(crate) fn to_cstring(s: &str, field: &str) -> Result<CString> {
    CString::new(s)
        .map_err(|_| LatticeError::invalid_arg(format!("{field} contains interior NUL byte")))
}

fn take_owned_bytes(ptr: *mut u8, len: usize) -> Vec<u8> {
    if ptr.is_null() || len == 0 {
        if !ptr.is_null() {
            unsafe {
                ffi::lattice_free_bytes(ptr, len);
            }
        }
        return Vec::new();
    }
    let out = unsafe { slice::from_raw_parts(ptr, len).to_vec() };
    unsafe {
        ffi::lattice_free_bytes(ptr, len);
    }
    out
}

fn take_owned_string(ptr: *mut c_char, len: usize) -> Result<String> {
    if ptr.is_null() {
        return Ok(String::new());
    }
    let out = unsafe {
        if len > 0 {
            let bytes = slice::from_raw_parts(ptr as *const u8, len);
            String::from_utf8_lossy(bytes).into_owned()
        } else {
            CStr::from_ptr(ptr).to_string_lossy().into_owned()
        }
    };
    unsafe {
        ffi::lattice_free_string(ptr);
    }
    Ok(out)
}

pub(crate) fn collect_vector_results(
    res_ptr: *mut ffi::lattice_vector_result,
) -> Result<Vec<VectorMatch>> {
    struct Guard(*mut ffi::lattice_vector_result);
    impl Drop for Guard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe { ffi::lattice_vector_result_free(self.0) };
            }
        }
    }
    let guard = Guard(res_ptr);
    let count = unsafe { ffi::lattice_vector_result_count(guard.0) };
    let mut out = Vec::with_capacity(count as usize);
    for i in 0..count {
        let mut node_id: NodeId = 0;
        let mut distance: f32 = 0.0;
        let rc = unsafe { ffi::lattice_vector_result_get(guard.0, i, &mut node_id, &mut distance) };
        check(rc)?;
        out.push(VectorMatch { node_id, distance });
    }
    Ok(out)
}

pub(crate) fn collect_fts_results(res_ptr: *mut ffi::lattice_fts_result) -> Result<Vec<FtsMatch>> {
    struct Guard(*mut ffi::lattice_fts_result);
    impl Drop for Guard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe { ffi::lattice_fts_result_free(self.0) };
            }
        }
    }
    let guard = Guard(res_ptr);
    let count = unsafe { ffi::lattice_fts_result_count(guard.0) };
    let mut out = Vec::with_capacity(count as usize);
    for i in 0..count {
        let mut node_id: NodeId = 0;
        let mut score: f32 = 0.0;
        let rc = unsafe { ffi::lattice_fts_result_get(guard.0, i, &mut node_id, &mut score) };
        check(rc)?;
        out.push(FtsMatch { node_id, score });
    }
    Ok(out)
}

pub(crate) fn with_context_options_v4<R>(
    options: &ContextOptions,
    f: impl FnOnce(&ffi::lattice_context_options_v4) -> Result<R>,
) -> Result<R> {
    let fts_label_c = match &options.fts_label {
        Some(s) => Some(to_cstring(s, "fts_label")?),
        None => None,
    };
    let fts_prop_c = match &options.fts_property {
        Some(s) => Some(to_cstring(s, "fts_property")?),
        None => None,
    };
    let vec_label_c = match &options.vector_label {
        Some(s) => Some(to_cstring(s, "vector_label")?),
        None => None,
    };
    let vec_prop_c = match &options.vector_property {
        Some(s) => Some(to_cstring(s, "vector_property")?),
        None => None,
    };
    let recency_prop_c = match &options.recency_property {
        Some(s) => Some(to_cstring(s, "recency_property")?),
        None => None,
    };
    let importance_prop_c = match &options.importance_property {
        Some(s) => Some(to_cstring(s, "importance_property")?),
        None => None,
    };
    let embed_model_c = match &options.embed_model {
        Some(s) => Some(to_cstring(s, "embed_model")?),
        None => None,
    };
    let rerank_model_c = match &options.rerank_model {
        Some(s) => Some(to_cstring(s, "rerank_model")?),
        None => None,
    };
    let rerank_prop_c = match &options.rerank_property {
        Some(s) => Some(to_cstring(s, "rerank_property")?),
        None => None,
    };
    let filter_prop_c = match &options.filter_property {
        Some(s) => Some(to_cstring(s, "filter_property")?),
        None => None,
    };

    let mut arena = ValueArena::new();
    let filter_c_val = match &options.filter_value {
        Some(v) => arena.encode(v),
        None => arena.encode(&Value::Null),
    };

    let (qtext_ptr, qtext_len) = match &options.query {
        Some(q) if !q.is_empty() => (q.as_ptr() as *const c_char, q.len()),
        Some(_) => (c"".as_ptr(), 0),
        None => (core::ptr::null(), 0),
    };

    let (qvec_ptr, qvec_dims) = match &options.query_vector {
        Some(v) if !v.is_empty() => (v.as_ptr(), v.len() as u32),
        _ => (core::ptr::null(), 0),
    };

    let (seeds_ptr, seeds_len) = if options.seeds.is_empty() {
        (core::ptr::null(), 0)
    } else {
        (options.seeds.as_ptr(), options.seeds.len())
    };

    let c_opts = ffi::lattice_context_options_v4 {
        struct_size: core::mem::size_of::<ffi::lattice_context_options_v4>(),
        query_text: qtext_ptr,
        query_text_len: qtext_len,
        fts_label: fts_label_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        fts_property: fts_prop_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        query_vector: qvec_ptr,
        query_vector_dims: qvec_dims,
        vector_label: vec_label_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        vector_property: vec_prop_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        seed_node_ids: seeds_ptr,
        seed_count: seeds_len,
        damping: options.damping,
        epsilon: options.epsilon,
        max_hops: options.max_hops,
        max_nodes: options.max_nodes,
        max_tokens: options.max_tokens,
        penalize_hubs: options.penalize_hubs,
        use_hash_embed: options.use_hash_embed,
        active_only: options.active_only,
        has_as_of_ms: options.as_of_ms.is_some(),
        as_of_ms: options.as_of_ms.unwrap_or(0),
        recency_half_life_ms: options.recency_half_life_ms,
        has_reference_time_ms: options.reference_time_ms.is_some(),
        reference_time_ms: options.reference_time_ms.unwrap_or(0),
        recency_property: recency_prop_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        importance_property: importance_prop_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        importance_weight: options.importance_weight,
        use_local_embed: options.use_local_embed,
        embed_model: embed_model_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        use_local_rerank: options.use_local_rerank,
        rerank_model: rerank_model_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        rerank_property: rerank_prop_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        has_window_start: options.window_start_ms.is_some(),
        window_start_ms: options.window_start_ms.unwrap_or(0),
        has_window_end: options.window_end_ms.is_some(),
        window_end_ms: options.window_end_ms.unwrap_or(0),
        window_strict: options.window_strict,
        filter_property: filter_prop_c
            .as_ref()
            .map_or(core::ptr::null(), |c| c.as_ptr()),
        filter_value: filter_c_val,
    };

    let out = f(&c_opts);
    drop(arena);
    out
}

pub(crate) fn build_context_result(
    raw_res: *mut ffi::lattice_context_result,
) -> Result<ContextResult> {
    struct Guard(*mut ffi::lattice_context_result);
    impl Drop for Guard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe { ffi::lattice_context_result_free(self.0) };
            }
        }
    }
    let guard = Guard(raw_res);

    let node_count = unsafe { ffi::lattice_context_result_node_count(guard.0) };
    let mut nodes = Vec::with_capacity(node_count as usize);
    for i in 0..node_count {
        let mut node_id: NodeId = 0;
        let mut score: f64 = 0.0;
        let mut hop: u16 = 0;
        let mut is_seed = false;
        let rc = unsafe {
            ffi::lattice_context_result_get_node(
                guard.0,
                i,
                &mut node_id,
                &mut score,
                &mut hop,
                &mut is_seed,
            )
        };
        check(rc)?;
        nodes.push(ContextNode {
            node_id,
            score,
            hop,
            is_seed,
        });
    }

    let edge_count = unsafe { ffi::lattice_context_result_edge_count(guard.0) };
    let mut edges = Vec::with_capacity(edge_count as usize);
    for i in 0..edge_count {
        let mut edge_id: EdgeId = 0;
        let mut source: NodeId = 0;
        let mut target: NodeId = 0;
        let mut type_ptr: *const c_char = core::ptr::null();
        let mut type_len: u32 = 0;
        let rc = unsafe {
            ffi::lattice_context_result_get_edge(
                guard.0,
                i,
                &mut edge_id,
                &mut source,
                &mut target,
                &mut type_ptr,
                &mut type_len,
            )
        };
        check(rc)?;
        let edge_type = if type_ptr.is_null() || type_len == 0 {
            String::new()
        } else {
            let bytes = unsafe { slice::from_raw_parts(type_ptr as *const u8, type_len as usize) };
            String::from_utf8_lossy(bytes).into_owned()
        };
        edges.push(ContextEdge {
            edge_id,
            source,
            target,
            edge_type,
        });
    }

    let mut text_ptr: *const c_char = core::ptr::null();
    let mut text_len: usize = 0;
    check(unsafe { ffi::lattice_context_result_text(guard.0, &mut text_ptr, &mut text_len) })?;
    let text = if text_ptr.is_null() || text_len == 0 {
        String::new()
    } else {
        let bytes = unsafe { slice::from_raw_parts(text_ptr as *const u8, text_len) };
        String::from_utf8_lossy(bytes).into_owned()
    };

    let mut json_ptr: *const c_char = core::ptr::null();
    let mut json_len: usize = 0;
    check(unsafe { ffi::lattice_context_result_json(guard.0, &mut json_ptr, &mut json_len) })?;
    let json = if json_ptr.is_null() || json_len == 0 {
        String::new()
    } else {
        let bytes = unsafe { slice::from_raw_parts(json_ptr as *const u8, json_len) };
        String::from_utf8_lossy(bytes).into_owned()
    };

    let mut estimated_tokens: u32 = 0;
    let mut truncated = false;
    check(unsafe {
        ffi::lattice_context_result_stats(guard.0, &mut estimated_tokens, &mut truncated)
    })?;

    Ok(ContextResult {
        nodes,
        edges,
        text,
        json,
        estimated_tokens,
        truncated,
    })
}
