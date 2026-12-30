//! Raw `extern "C"` declarations matching `include/lattice.h`.
//!
//! All declarations use `core::ffi` / `std::ffi` primitives directly so the
//! crate builds offline with zero external runtime dependencies.

#![allow(non_camel_case_types, dead_code)]

use core::ffi::{c_char, c_int};

// Opaque C handle types (ZSTs behind raw pointers, matching C incomplete struct types).
#[repr(C)]
pub struct lattice_database {
    _private: [u8; 0],
}

#[repr(C)]
pub struct lattice_txn {
    _private: [u8; 0],
}

#[repr(C)]
pub struct lattice_query {
    _private: [u8; 0],
}

#[repr(C)]
pub struct lattice_result {
    _private: [u8; 0],
}

#[repr(C)]
pub struct lattice_packed_result {
    _private: [u8; 0],
}

#[repr(C)]
pub struct lattice_vector_result {
    _private: [u8; 0],
}

#[repr(C)]
pub struct lattice_fts_result {
    _private: [u8; 0],
}

#[repr(C)]
pub struct lattice_edge_result {
    _private: [u8; 0],
}

#[repr(C)]
pub struct lattice_ppr_result {
    _private: [u8; 0],
}

#[repr(C)]
pub struct lattice_context_result {
    _private: [u8; 0],
}

pub type lattice_node_id = u64;
pub type lattice_edge_id = u64;
pub type lattice_error = c_int;
pub type lattice_txn_mode = c_int;
pub type lattice_value_type = c_int;
pub type lattice_query_error_stage = c_int;
pub type lattice_entity_match_kind = c_int;
pub type lattice_checkpoint_mode = c_int;
pub type lattice_forget_mode = c_int;

// Error codes (`lattice_error`)
pub const LATTICE_OK: lattice_error = 0;
pub const LATTICE_ERROR: lattice_error = -1;
pub const LATTICE_ERROR_IO: lattice_error = -2;
pub const LATTICE_ERROR_CORRUPTION: lattice_error = -3;
pub const LATTICE_ERROR_NOT_FOUND: lattice_error = -4;
pub const LATTICE_ERROR_ALREADY_EXISTS: lattice_error = -5;
pub const LATTICE_ERROR_INVALID_ARG: lattice_error = -6;
pub const LATTICE_ERROR_TXN_ABORTED: lattice_error = -7;
pub const LATTICE_ERROR_LOCK_TIMEOUT: lattice_error = -8;
pub const LATTICE_ERROR_READ_ONLY: lattice_error = -9;
pub const LATTICE_ERROR_FULL: lattice_error = -10;
pub const LATTICE_ERROR_VERSION_MISMATCH: lattice_error = -11;
pub const LATTICE_ERROR_CHECKSUM: lattice_error = -12;
pub const LATTICE_ERROR_OUT_OF_MEMORY: lattice_error = -13;
pub const LATTICE_ERROR_UNSUPPORTED: lattice_error = -14;
pub const LATTICE_ERROR_VALUE_TOO_LARGE: lattice_error = -15;
pub const LATTICE_ERROR_DATABASE_LOCKED: lattice_error = -16;
pub const LATTICE_ERROR_HAS_RELATIONSHIPS: lattice_error = -17;
pub const LATTICE_ERROR_CONFIG_MISMATCH: lattice_error = -18;
pub const LATTICE_ERROR_NEEDS_NEWER_WRITER: lattice_error = -19;

// Transaction modes (`lattice_txn_mode`)
pub const LATTICE_TXN_READ_ONLY: lattice_txn_mode = 0;
pub const LATTICE_TXN_READ_WRITE: lattice_txn_mode = 1;

// Value types (`lattice_value_type`)
pub const LATTICE_VALUE_NULL: lattice_value_type = 0;
pub const LATTICE_VALUE_BOOL: lattice_value_type = 1;
pub const LATTICE_VALUE_INT: lattice_value_type = 2;
pub const LATTICE_VALUE_FLOAT: lattice_value_type = 3;
pub const LATTICE_VALUE_STRING: lattice_value_type = 4;
pub const LATTICE_VALUE_BYTES: lattice_value_type = 5;
pub const LATTICE_VALUE_VECTOR: lattice_value_type = 6;
pub const LATTICE_VALUE_LIST: lattice_value_type = 7;
pub const LATTICE_VALUE_MAP: lattice_value_type = 8;
pub const LATTICE_VALUE_SPAN: lattice_value_type = 9;

// Sync modes (`lattice_sync_mode`)
pub const LATTICE_SYNC_MODE_DEFAULT: u8 = 0;
pub const LATTICE_SYNC_MODE_FULL: u8 = 1;
pub const LATTICE_SYNC_MODE_NORMAL: u8 = 2;

// Full fsync modes (`lattice_full_fsync`)
pub const LATTICE_FULL_FSYNC_DEFAULT: u8 = 0;
pub const LATTICE_FULL_FSYNC_OFF: u8 = 1;
pub const LATTICE_FULL_FSYNC_ON: u8 = 2;

// Vector metrics (`lattice_vector_metric`)
pub const LATTICE_VECTOR_METRIC_DEFAULT: u8 = 0;
pub const LATTICE_VECTOR_METRIC_COSINE: u8 = 1;
pub const LATTICE_VECTOR_METRIC_EUCLIDEAN: u8 = 2;
pub const LATTICE_VECTOR_METRIC_DOT_PRODUCT: u8 = 3;

// Changefeed retention (`lattice_changefeed_retention`)
pub const LATTICE_CHANGEFEED_RETENTION_DEFAULT: u8 = 0;
pub const LATTICE_CHANGEFEED_RETENTION_ALL: u8 = 1;
pub const LATTICE_CHANGEFEED_RETENTION_LAST: u8 = 2;
pub const LATTICE_CHANGEFEED_RETENTION_AGE: u8 = 3;
pub const LATTICE_CHANGEFEED_RETENTION_OFF: u8 = 4;

// Checkpoint modes (`lattice_checkpoint_mode`)
pub const LATTICE_CHECKPOINT_PASSIVE: lattice_checkpoint_mode = 0;
pub const LATTICE_CHECKPOINT_FULL: lattice_checkpoint_mode = 1;
pub const LATTICE_CHECKPOINT_TRUNCATE: lattice_checkpoint_mode = 2;

// Query stages (`lattice_query_error_stage`)
pub const LATTICE_QUERY_STAGE_NONE: lattice_query_error_stage = 0;
pub const LATTICE_QUERY_STAGE_PARSE: lattice_query_error_stage = 1;
pub const LATTICE_QUERY_STAGE_SEMANTIC: lattice_query_error_stage = 2;
pub const LATTICE_QUERY_STAGE_PLAN: lattice_query_error_stage = 3;
pub const LATTICE_QUERY_STAGE_EXECUTION: lattice_query_error_stage = 4;

// Entity match kinds (`lattice_entity_match_kind`)
pub const LATTICE_ENTITY_MATCH_NONE: lattice_entity_match_kind = 0;
pub const LATTICE_ENTITY_MATCH_EXACT: lattice_entity_match_kind = 1;
pub const LATTICE_ENTITY_MATCH_ALIAS: lattice_entity_match_kind = 2;
pub const LATTICE_ENTITY_MATCH_FUZZY: lattice_entity_match_kind = 3;
pub const LATTICE_ENTITY_MATCH_SEMANTIC: lattice_entity_match_kind = 4;
pub const LATTICE_ENTITY_MATCH_CREATED: lattice_entity_match_kind = 5;

// Provenance cascade forget modes (`lattice_forget_mode`)
pub const LATTICE_FORGET_HARD_DELETE: lattice_forget_mode = 0;
pub const LATTICE_FORGET_TOMBSTONE: lattice_forget_mode = 1;

pub const LATTICE_PACKED_RESULT_MAGIC: u32 = 0x4C50_5231;
pub const LATTICE_PACKED_RESULT_VERSION: u32 = 1;

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_string_val {
    pub ptr: *const c_char,
    pub len: usize,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_bytes_val {
    pub ptr: *const u8,
    pub len: usize,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_vector_val {
    pub ptr: *const f32,
    pub dimensions: u32,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_list {
    pub items: *mut lattice_value,
    pub len: usize,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_map {
    pub entries: *mut lattice_map_entry,
    pub len: usize,
}

#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub struct lattice_span {
    pub blob_id: u64,
    pub offset: u32,
    pub length: u32,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub union lattice_value_data {
    pub bool_val: bool,
    pub int_val: i64,
    pub float_val: f64,
    pub string_val: lattice_string_val,
    pub bytes_val: lattice_bytes_val,
    pub vector_val: lattice_vector_val,
    pub list_val: *mut lattice_list,
    pub map_val: *mut lattice_map,
    pub span_val: lattice_span,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_value {
    pub r#type: lattice_value_type,
    pub data: lattice_value_data,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_map_entry {
    pub key: *const c_char,
    pub key_len: usize,
    pub value: lattice_value,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_open_options_v5 {
    pub struct_size: usize,
    pub create: bool,
    pub read_only: bool,
    pub cache_size_mb: u32,
    pub page_size: u32,
    pub enable_vector: bool,
    pub vector_dimensions: u16,
    pub enable_wal: bool,
    pub enable_adjacency_cache: bool,
    pub lock: bool,
    pub sync_mode: u8,
    pub full_fsync: u8,
    pub vector_metric: u8,
    pub vector_m: u16,
    pub vector_ef_construction: u16,
    pub changefeed_retention: u8,
    pub changefeed_retention_value: u64,
}

#[repr(C)]
#[derive(Copy, Clone, Default)]
pub struct lattice_checkpoint_stats {
    pub pages_flushed: u32,
    pub duration_ns: u64,
    pub checkpoint_lsn: u64,
    pub wal_truncated: bool,
}

#[repr(C)]
#[derive(Copy, Clone, Default)]
pub struct lattice_backup_stats {
    pub bytes_copied: u64,
    pub pages_copied: u32,
    pub pages_flushed: u32,
    pub duration_ns: u64,
}

#[repr(C)]
#[derive(Copy, Clone, Default)]
pub struct lattice_merge_stats {
    pub nodes_added: u64,
    pub nodes_modified: u64,
    pub nodes_deleted: u64,
    pub edges_added: u64,
    pub edges_modified: u64,
    pub edges_deleted: u64,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_property_entry {
    pub key: *const c_char,
    pub value: lattice_value,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_node_spec {
    pub labels: *const *const c_char,
    pub label_count: u32,
    pub properties: *const lattice_property_entry,
    pub property_count: u32,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_edge_spec {
    pub source: lattice_node_id,
    pub target: lattice_node_id,
    pub edge_type: *const c_char,
    pub properties: *const lattice_property_entry,
    pub property_count: u32,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_query_param {
    pub name: *const c_char,
    pub value: lattice_value,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_context_options {
    pub query_text: *const c_char,
    pub query_text_len: usize,
    pub fts_label: *const c_char,
    pub fts_property: *const c_char,
    pub query_vector: *const f32,
    pub query_vector_dims: u32,
    pub vector_label: *const c_char,
    pub vector_property: *const c_char,
    pub seed_node_ids: *const lattice_node_id,
    pub seed_count: usize,
    pub damping: f64,
    pub epsilon: f64,
    pub max_hops: u16,
    pub max_nodes: u32,
    pub max_tokens: u32,
    pub penalize_hubs: bool,
    pub use_hash_embed: bool,
    pub active_only: bool,
    pub has_as_of_ms: bool,
    pub as_of_ms: i64,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_context_options_v3 {
    pub struct_size: usize,
    pub query_text: *const c_char,
    pub query_text_len: usize,
    pub fts_label: *const c_char,
    pub fts_property: *const c_char,
    pub query_vector: *const f32,
    pub query_vector_dims: u32,
    pub vector_label: *const c_char,
    pub vector_property: *const c_char,
    pub seed_node_ids: *const lattice_node_id,
    pub seed_count: usize,
    pub damping: f64,
    pub epsilon: f64,
    pub max_hops: u16,
    pub max_nodes: u32,
    pub max_tokens: u32,
    pub penalize_hubs: bool,
    pub use_hash_embed: bool,
    pub active_only: bool,
    pub has_as_of_ms: bool,
    pub as_of_ms: i64,
    pub recency_half_life_ms: u64,
    pub has_reference_time_ms: bool,
    pub reference_time_ms: i64,
    pub recency_property: *const c_char,
    pub importance_property: *const c_char,
    pub importance_weight: f64,
    pub use_local_embed: bool,
    pub embed_model: *const c_char,
    pub use_local_rerank: bool,
    pub rerank_model: *const c_char,
    pub rerank_property: *const c_char,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_context_options_v4 {
    pub struct_size: usize,
    pub query_text: *const c_char,
    pub query_text_len: usize,
    pub fts_label: *const c_char,
    pub fts_property: *const c_char,
    pub query_vector: *const f32,
    pub query_vector_dims: u32,
    pub vector_label: *const c_char,
    pub vector_property: *const c_char,
    pub seed_node_ids: *const lattice_node_id,
    pub seed_count: usize,
    pub damping: f64,
    pub epsilon: f64,
    pub max_hops: u16,
    pub max_nodes: u32,
    pub max_tokens: u32,
    pub penalize_hubs: bool,
    pub use_hash_embed: bool,
    pub active_only: bool,
    pub has_as_of_ms: bool,
    pub as_of_ms: i64,
    pub recency_half_life_ms: u64,
    pub has_reference_time_ms: bool,
    pub reference_time_ms: i64,
    pub recency_property: *const c_char,
    pub importance_property: *const c_char,
    pub importance_weight: f64,
    pub use_local_embed: bool,
    pub embed_model: *const c_char,
    pub use_local_rerank: bool,
    pub rerank_model: *const c_char,
    pub rerank_property: *const c_char,
    pub has_window_start: bool,
    pub window_start_ms: i64,
    pub has_window_end: bool,
    pub window_end_ms: i64,
    pub window_strict: bool,
    pub filter_property: *const c_char,
    pub filter_value: lattice_value,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_temporal_edge_options {
    pub struct_size: usize,
    pub source_id: lattice_node_id,
    pub target_id: lattice_node_id,
    pub edge_type: *const c_char,
    pub valid_from_ms: i64,
    pub properties: *const lattice_property_entry,
    pub property_count: u32,
    pub disable_supersede_active: bool,
    pub disable_coalesce_same_target: bool,
    pub valid_from_key: *const c_char,
    pub valid_to_key: *const c_char,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_forget_closure_options {
    pub struct_size: usize,
    pub mode: lattice_forget_mode,
    pub child_edge_types: *const *const c_char,
    pub child_edge_type_count: usize,
    pub use_custom_child_edge_types: bool,
    pub provenance_edge_types: *const *const c_char,
    pub provenance_edge_type_count: usize,
    pub use_custom_provenance_edge_types: bool,
    pub preserve_property: *const c_char,
    pub remove_labels: *const *const c_char,
    pub remove_label_count: usize,
    pub has_timestamp_ms: bool,
    pub timestamp_ms: i64,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_resolve_entity_options {
    pub struct_size: usize,
    pub label: *const c_char,
    pub name: *const c_char,
    pub name_len: usize,
    pub name_property: *const c_char,
    pub aliases_property: *const c_char,
    pub vector_property: *const c_char,
    pub query_vector: *const f32,
    pub query_vector_dims: u32,
    pub max_edit_distance: u32,
    pub max_vector_distance: f32,
    pub disable_fuzzy: bool,
    pub use_hash_embed: bool,
    pub create_if_missing: bool,
    pub record_alias: bool,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_resolve_entity_result {
    pub found: bool,
    pub created: bool,
    pub node_id: lattice_node_id,
    pub match_kind: lattice_entity_match_kind,
    pub confidence: f64,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_index_options {
    pub struct_size: usize,
    pub max_file_bytes: usize,
    pub chunk_max_chars: usize,
    pub embed_model: *const c_char,
    pub hash_embed_dims: u16,
    pub disable_prune_deleted: bool,
    pub disable_gitignore: bool,
    pub use_hash_embed: bool,
    pub use_local_embed: bool,
}

#[repr(C)]
#[derive(Copy, Clone, Default)]
pub struct lattice_index_stats {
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

#[repr(C)]
#[derive(Copy, Clone)]
pub struct lattice_hierarchy_options {
    pub struct_size: usize,
    pub levels: u8,
    pub base_resolution: f64,
    pub resolution_scale: f64,
    pub label: *const c_char,
    pub relationship_type: *const c_char,
    pub summary_max_entities: u32,
    pub disable_incremental: bool,
}

#[repr(C)]
#[derive(Copy, Clone, Default)]
pub struct lattice_hierarchy_stats {
    pub levels_built: u32,
    pub communities_created: u32,
    pub communities_updated: u32,
    pub communities_unchanged: u32,
    pub communities_removed: u32,
    pub modularity: f64,
}

#[repr(C)]
#[derive(Copy, Clone, Default)]
pub struct lattice_snapshot_delta_info {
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

#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct lattice_fts_index_options {
    pub use_stemming: bool,
    pub split_identifiers: bool,
    pub trigrams: bool,
    pub remove_stop_words: bool,
    pub remove_accents: bool,
}

extern "C" {
    // Database lifecycle, checkpoint, backup, branching, serialization
    pub fn lattice_open_v5(
        path: *const c_char,
        options: *const lattice_open_options_v5,
        db_out: *mut *mut lattice_database,
    ) -> lattice_error;
    pub fn lattice_open_encrypted(
        path: *const c_char,
        encryption_key: *const u8,
        key_len: usize,
        options: *const lattice_open_options_v5,
        db_out: *mut *mut lattice_database,
    ) -> lattice_error;
    pub fn lattice_close(db: *mut lattice_database) -> lattice_error;
    pub fn lattice_checkpoint(
        db: *mut lattice_database,
        mode: lattice_checkpoint_mode,
        stats_out: *mut lattice_checkpoint_stats,
    ) -> lattice_error;
    pub fn lattice_database_backup(
        db: *mut lattice_database,
        dest_path: *const c_char,
        stats_out: *mut lattice_backup_stats,
    ) -> lattice_error;
    pub fn lattice_database_fork(
        db: *mut lattice_database,
        fork_out: *mut *mut lattice_database,
    ) -> lattice_error;
    pub fn lattice_database_diff_json(
        branch_db: *mut lattice_database,
        base_db: *mut lattice_database,
        json_out: *mut *mut c_char,
        len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_database_merge_fork(
        target_db: *mut lattice_database,
        fork_db: *mut lattice_database,
        stats_out: *mut lattice_merge_stats,
    ) -> lattice_error;
    pub fn lattice_serialize(
        db: *mut lattice_database,
        bytes_out: *mut *mut u8,
        len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_deserialize_v5(
        bytes: *const u8,
        len: usize,
        options: *const lattice_open_options_v5,
        db_out: *mut *mut lattice_database,
    ) -> lattice_error;
    pub fn lattice_free_bytes(bytes: *mut u8, len: usize);
    pub fn lattice_free_string(str_ptr: *mut c_char);
    pub fn lattice_value_free(value: *mut lattice_value);
    pub fn lattice_free_node_ids(node_ids: *mut lattice_node_id, count: usize);
    pub fn lattice_free_edge_ids(edge_ids: *mut lattice_edge_id, count: usize);
    pub fn lattice_free_vector(vector: *mut f32, dimensions: u32);

    // Transactions
    pub fn lattice_begin(
        db: *mut lattice_database,
        mode: lattice_txn_mode,
        txn_out: *mut *mut lattice_txn,
    ) -> lattice_error;
    pub fn lattice_commit(txn: *mut lattice_txn) -> lattice_error;
    pub fn lattice_rollback(txn: *mut lattice_txn) -> lattice_error;

    // Nodes, edges, properties, vectors, batches, entity resolution
    pub fn lattice_node_create(
        txn: *mut lattice_txn,
        label: *const c_char,
        node_out: *mut lattice_node_id,
    ) -> lattice_error;
    pub fn lattice_node_add_label(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        label: *const c_char,
    ) -> lattice_error;
    pub fn lattice_node_remove_label(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        label: *const c_char,
    ) -> lattice_error;
    pub fn lattice_node_delete(txn: *mut lattice_txn, node_id: lattice_node_id) -> lattice_error;
    pub fn lattice_node_detach_delete(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
    ) -> lattice_error;
    pub fn lattice_node_set_property(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        key: *const c_char,
        value: *const lattice_value,
    ) -> lattice_error;
    pub fn lattice_node_get_property(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        key: *const c_char,
        value_out: *mut lattice_value,
    ) -> lattice_error;
    pub fn lattice_node_get_properties(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        value_out: *mut lattice_value,
    ) -> lattice_error;
    pub fn lattice_node_exists(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        exists_out: *mut bool,
    ) -> lattice_error;
    pub fn lattice_node_get_labels(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        labels_out: *mut *mut c_char,
    ) -> lattice_error;
    pub fn lattice_node_set_vector(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        key: *const c_char,
        vector: *const f32,
        dimensions: u32,
    ) -> lattice_error;
    pub fn lattice_node_get_vector(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        key: *const c_char,
        vector_out: *mut *mut f32,
        dimensions_out: *mut u32,
    ) -> lattice_error;
    pub fn lattice_node_remove_vector(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        key: *const c_char,
    ) -> lattice_error;
    pub fn lattice_node_has_vector(
        txn: *mut lattice_txn,
        node_id: lattice_node_id,
        key: *const c_char,
        has_vector_out: *mut bool,
    ) -> lattice_error;
    pub fn lattice_edge_create(
        txn: *mut lattice_txn,
        source: lattice_node_id,
        target: lattice_node_id,
        edge_type: *const c_char,
        edge_out: *mut lattice_edge_id,
    ) -> lattice_error;
    pub fn lattice_edge_delete(
        txn: *mut lattice_txn,
        source: lattice_node_id,
        target: lattice_node_id,
        edge_type: *const c_char,
    ) -> lattice_error;
    pub fn lattice_edge_set_property(
        txn: *mut lattice_txn,
        edge_id: lattice_edge_id,
        key: *const c_char,
        value: *const lattice_value,
    ) -> lattice_error;
    pub fn lattice_edge_get_property(
        txn: *mut lattice_txn,
        edge_id: lattice_edge_id,
        key: *const c_char,
        value_out: *mut lattice_value,
    ) -> lattice_error;
    pub fn lattice_batch_insert_nodes(
        txn: *mut lattice_txn,
        nodes: *const lattice_node_spec,
        count: u32,
        node_ids_out: *mut lattice_node_id,
        count_out: *mut u32,
    ) -> lattice_error;
    pub fn lattice_batch_insert_edges(
        txn: *mut lattice_txn,
        edges: *const lattice_edge_spec,
        count: u32,
        edge_ids_out: *mut lattice_edge_id,
        count_out: *mut u32,
    ) -> lattice_error;
    pub fn lattice_node_upsert_by_key(
        txn: *mut lattice_txn,
        label: *const c_char,
        key_property: *const c_char,
        key_value: *const lattice_value,
        properties: *const lattice_property_entry,
        property_count: u32,
        node_id_out: *mut lattice_node_id,
        created_out: *mut bool,
    ) -> lattice_error;
    pub fn lattice_edge_assert_temporal(
        txn: *mut lattice_txn,
        options: *const lattice_temporal_edge_options,
        edge_id_out: *mut lattice_edge_id,
        superseded_count_out: *mut u32,
    ) -> lattice_error;
    pub fn lattice_forget_closure(
        txn: *mut lattice_txn,
        root_ids: *const lattice_node_id,
        root_count: usize,
        options: *const lattice_forget_closure_options,
        roots_processed_out: *mut u32,
        derived_affected_out: *mut u32,
    ) -> lattice_error;
    pub fn lattice_resolve_entity(
        txn: *mut lattice_txn,
        options: *const lattice_resolve_entity_options,
        result_out: *mut lattice_resolve_entity_result,
    ) -> lattice_error;

    // Schema / index declarations
    pub fn lattice_node_property_index_create(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
    ) -> lattice_error;
    pub fn lattice_node_property_index_drop(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
    ) -> lattice_error;
    pub fn lattice_node_fts_index_create(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
    ) -> lattice_error;
    pub fn lattice_node_fts_index_create_with_options(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
        options: *const lattice_fts_index_options,
    ) -> lattice_error;
    pub fn lattice_node_fts_index_drop(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
    ) -> lattice_error;
    pub fn lattice_node_fts_index_exists(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
        exists_out: *mut bool,
    ) -> lattice_error;
    pub fn lattice_edge_fts_index_create(
        db: *mut lattice_database,
        edge_type: *const c_char,
        property: *const c_char,
    ) -> lattice_error;
    pub fn lattice_edge_fts_index_create_with_options(
        db: *mut lattice_database,
        edge_type: *const c_char,
        property: *const c_char,
        options: *const lattice_fts_index_options,
    ) -> lattice_error;
    pub fn lattice_edge_fts_index_drop(
        db: *mut lattice_database,
        edge_type: *const c_char,
        property: *const c_char,
    ) -> lattice_error;
    pub fn lattice_edge_fts_index_exists(
        db: *mut lattice_database,
        edge_type: *const c_char,
        property: *const c_char,
        exists_out: *mut bool,
    ) -> lattice_error;
    pub fn lattice_node_vector_index_create(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
        dimensions: u16,
        metric: u8,
        m: u16,
        ef_construction: u16,
    ) -> lattice_error;
    pub fn lattice_node_vector_index_drop(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
    ) -> lattice_error;
    pub fn lattice_node_vector_index_exists(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
        exists_out: *mut bool,
    ) -> lattice_error;

    // Vector & FTS direct search
    pub fn lattice_vector_search(
        db: *mut lattice_database,
        vector: *const f32,
        dimensions: u32,
        k: u32,
        ef_search: u16,
        result_out: *mut *mut lattice_vector_result,
    ) -> lattice_error;
    pub fn lattice_vector_search_txn(
        txn: *mut lattice_txn,
        vector: *const f32,
        dimensions: u32,
        k: u32,
        ef_search: u16,
        result_out: *mut *mut lattice_vector_result,
    ) -> lattice_error;
    pub fn lattice_vector_search_index(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
        vector: *const f32,
        dimensions: u32,
        k: u32,
        ef_search: u16,
        result_out: *mut *mut lattice_vector_result,
    ) -> lattice_error;
    pub fn lattice_vector_search_index_txn(
        txn: *mut lattice_txn,
        label: *const c_char,
        property: *const c_char,
        vector: *const f32,
        dimensions: u32,
        k: u32,
        ef_search: u16,
        result_out: *mut *mut lattice_vector_result,
    ) -> lattice_error;
    pub fn lattice_vector_search_filtered(
        db: *mut lattice_database,
        label: *const c_char,
        vector_property: *const c_char,
        vector: *const f32,
        dimensions: u32,
        k: u32,
        ef_search: u16,
        filter_property: *const c_char,
        filter_value: *const lattice_value,
        result_out: *mut *mut lattice_vector_result,
    ) -> lattice_error;
    pub fn lattice_vector_search_filtered_txn(
        txn: *mut lattice_txn,
        label: *const c_char,
        vector_property: *const c_char,
        vector: *const f32,
        dimensions: u32,
        k: u32,
        ef_search: u16,
        filter_property: *const c_char,
        filter_value: *const lattice_value,
        result_out: *mut *mut lattice_vector_result,
    ) -> lattice_error;
    pub fn lattice_vector_result_count(result: *mut lattice_vector_result) -> u32;
    pub fn lattice_vector_result_get(
        result: *mut lattice_vector_result,
        index: u32,
        node_id_out: *mut lattice_node_id,
        distance_out: *mut f32,
    ) -> lattice_error;
    pub fn lattice_vector_result_free(result: *mut lattice_vector_result);

    pub fn lattice_fts_search(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
        query: *const c_char,
        query_len: usize,
        limit: u32,
        result_out: *mut *mut lattice_fts_result,
    ) -> lattice_error;
    pub fn lattice_fts_search_txn(
        txn: *mut lattice_txn,
        label: *const c_char,
        property: *const c_char,
        query: *const c_char,
        query_len: usize,
        limit: u32,
        result_out: *mut *mut lattice_fts_result,
    ) -> lattice_error;
    pub fn lattice_fts_search_filtered(
        db: *mut lattice_database,
        label: *const c_char,
        property: *const c_char,
        query: *const c_char,
        limit: u32,
        filter_property: *const c_char,
        filter_value: *const lattice_value,
        result_out: *mut *mut lattice_fts_result,
    ) -> lattice_error;
    pub fn lattice_fts_search_filtered_txn(
        txn: *mut lattice_txn,
        label: *const c_char,
        property: *const c_char,
        query: *const c_char,
        limit: u32,
        filter_property: *const c_char,
        filter_value: *const lattice_value,
        result_out: *mut *mut lattice_fts_result,
    ) -> lattice_error;
    pub fn lattice_fts_result_count(result: *mut lattice_fts_result) -> u32;
    pub fn lattice_fts_result_get(
        result: *mut lattice_fts_result,
        index: u32,
        node_id_out: *mut lattice_node_id,
        score_out: *mut f32,
    ) -> lattice_error;
    pub fn lattice_fts_result_free(result: *mut lattice_fts_result);

    // Cypher query preparation, binding, execution, diagnostics, results, and LPR1 packed path
    pub fn lattice_query_prepare(
        db: *mut lattice_database,
        cypher: *const c_char,
        query_out: *mut *mut lattice_query,
    ) -> lattice_error;
    pub fn lattice_query_bind(
        query: *mut lattice_query,
        name: *const c_char,
        value: *const lattice_value,
    ) -> lattice_error;
    pub fn lattice_query_bind_vector(
        query: *mut lattice_query,
        name: *const c_char,
        vector: *const f32,
        dimensions: u32,
    ) -> lattice_error;
    pub fn lattice_query_execute(
        query: *mut lattice_query,
        txn: *mut lattice_txn,
        result_out: *mut *mut lattice_result,
    ) -> lattice_error;
    pub fn lattice_query_writes(query: *mut lattice_query) -> bool;
    pub fn lattice_query_last_error_stage(query: *mut lattice_query) -> lattice_query_error_stage;
    pub fn lattice_query_last_error_message(query: *mut lattice_query) -> *const c_char;
    pub fn lattice_query_last_error_code(query: *mut lattice_query) -> *const c_char;
    pub fn lattice_query_last_error_has_location(query: *mut lattice_query) -> bool;
    pub fn lattice_query_last_error_line(query: *mut lattice_query) -> u32;
    pub fn lattice_query_last_error_column(query: *mut lattice_query) -> u32;
    pub fn lattice_query_last_error_length(query: *mut lattice_query) -> u32;
    pub fn lattice_query_free(query: *mut lattice_query);

    pub fn lattice_result_next(result: *mut lattice_result) -> bool;
    pub fn lattice_result_column_count(result: *mut lattice_result) -> u32;
    pub fn lattice_result_column_name(result: *mut lattice_result, index: u32) -> *const c_char;
    pub fn lattice_result_get(
        result: *mut lattice_result,
        index: u32,
        value_out: *mut lattice_value,
    ) -> lattice_error;
    pub fn lattice_result_free(result: *mut lattice_result);

    pub fn lattice_database_query_packed(
        db: *mut lattice_database,
        cypher: *const c_char,
        cypher_len: usize,
        params: *const lattice_query_param,
        param_count: usize,
        result_out: *mut *mut lattice_packed_result,
    ) -> lattice_error;
    pub fn lattice_packed_result_data(
        result: *mut lattice_packed_result,
        data_out: *mut *const u8,
        len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_packed_result_error_stage(
        result: *mut lattice_packed_result,
    ) -> lattice_query_error_stage;
    pub fn lattice_packed_result_error_message(result: *mut lattice_packed_result)
        -> *const c_char;
    pub fn lattice_packed_result_error_code(result: *mut lattice_packed_result) -> *const c_char;
    pub fn lattice_packed_result_error_has_location(
        result: *mut lattice_packed_result,
        line_out: *mut u32,
        column_out: *mut u32,
        length_out: *mut u32,
    ) -> bool;
    pub fn lattice_packed_result_free(result: *mut lattice_packed_result);

    // GraphRAG context retrieval & directory indexing
    pub fn lattice_retrieve_context(
        db: *mut lattice_database,
        options: *const lattice_context_options,
        result_out: *mut *mut lattice_context_result,
    ) -> lattice_error;
    pub fn lattice_retrieve_context_txn(
        txn: *mut lattice_txn,
        options: *const lattice_context_options,
        result_out: *mut *mut lattice_context_result,
    ) -> lattice_error;
    pub fn lattice_retrieve_context_v3(
        db: *mut lattice_database,
        options: *const lattice_context_options_v3,
        result_out: *mut *mut lattice_context_result,
    ) -> lattice_error;
    pub fn lattice_retrieve_context_txn_v3(
        txn: *mut lattice_txn,
        options: *const lattice_context_options_v3,
        result_out: *mut *mut lattice_context_result,
    ) -> lattice_error;
    pub fn lattice_retrieve_context_v4(
        db: *mut lattice_database,
        options: *const lattice_context_options_v4,
        result_out: *mut *mut lattice_context_result,
    ) -> lattice_error;
    pub fn lattice_retrieve_context_txn_v4(
        txn: *mut lattice_txn,
        options: *const lattice_context_options_v4,
        result_out: *mut *mut lattice_context_result,
    ) -> lattice_error;
    pub fn lattice_context_result_node_count(result: *mut lattice_context_result) -> u32;
    pub fn lattice_context_result_get_node(
        result: *mut lattice_context_result,
        index: u32,
        node_id_out: *mut lattice_node_id,
        score_out: *mut f64,
        hop_out: *mut u16,
        is_seed_out: *mut bool,
    ) -> lattice_error;
    pub fn lattice_context_result_edge_count(result: *mut lattice_context_result) -> u32;
    pub fn lattice_context_result_get_edge(
        result: *mut lattice_context_result,
        index: u32,
        edge_id_out: *mut lattice_edge_id,
        source_out: *mut lattice_node_id,
        target_out: *mut lattice_node_id,
        edge_type_out: *mut *const c_char,
        edge_type_len_out: *mut u32,
    ) -> lattice_error;
    pub fn lattice_context_result_text(
        result: *mut lattice_context_result,
        text_out: *mut *const c_char,
        len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_context_result_json(
        result: *mut lattice_context_result,
        json_out: *mut *const c_char,
        len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_context_result_stats(
        result: *mut lattice_context_result,
        estimated_tokens_out: *mut u32,
        truncated_out: *mut bool,
    ) -> lattice_error;
    pub fn lattice_context_result_free(result: *mut lattice_context_result);

    pub fn lattice_index_directory(
        db: *mut lattice_database,
        dir_path: *const c_char,
        options: *const lattice_index_options,
        stats_out: *mut lattice_index_stats,
    ) -> lattice_error;

    // Hierarchical Leiden community materialization (Global GraphRAG)
    pub fn lattice_refresh_hierarchy(
        db: *mut lattice_database,
        options: *const lattice_hierarchy_options,
        stats_out: *mut lattice_hierarchy_stats,
    ) -> lattice_error;
    pub fn lattice_set_community_summary(
        db: *mut lattice_database,
        community_node_id: lattice_node_id,
        summary: *const c_char,
        summary_len: usize,
    ) -> lattice_error;
    pub fn lattice_set_community_summary_txn(
        txn: *mut lattice_txn,
        community_node_id: lattice_node_id,
        summary: *const c_char,
        summary_len: usize,
    ) -> lattice_error;

    // Incremental encrypted (LENC) & plaintext (.ltdb) snapshot deltas
    pub fn lattice_database_snapshot_manifest(
        db: *mut lattice_database,
        manifest_out: *mut *mut u8,
        manifest_len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_database_snapshot_diff(
        db: *mut lattice_database,
        base_manifest: *const u8,
        base_manifest_len: usize,
        delta_out: *mut *mut u8,
        delta_len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_snapshot_manifest_bytes(
        db_bytes: *const u8,
        db_len: usize,
        manifest_out: *mut *mut u8,
        manifest_len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_snapshot_diff_bytes(
        base_manifest: *const u8,
        base_manifest_len: usize,
        target_bytes: *const u8,
        target_len: usize,
        delta_out: *mut *mut u8,
        delta_len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_snapshot_apply_bytes(
        base_bytes: *const u8,
        base_len: usize,
        delta_bytes: *const u8,
        delta_len: usize,
        target_out: *mut *mut u8,
        target_len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_snapshot_inspect_delta(
        delta_bytes: *const u8,
        delta_len: usize,
        info_out: *mut lattice_snapshot_delta_info,
    ) -> lattice_error;

    // Embeddings & Reranking
    pub fn lattice_hash_embed(
        text: *const c_char,
        text_len: usize,
        dimensions: u16,
        vector_out: *mut *mut f32,
        dims_out: *mut u32,
    ) -> lattice_error;
    pub fn lattice_hash_embed_free(vector: *mut f32, dimensions: u32);
    pub fn lattice_local_embed(
        text: *const c_char,
        text_len: usize,
        model: *const c_char,
        vector_out: *mut *mut f32,
        dims_out: *mut u32,
    ) -> lattice_error;
    pub fn lattice_local_embed_batch(
        texts: *const *const c_char,
        text_lens: *const usize,
        count: usize,
        model: *const c_char,
        vectors_flat_out: *mut *mut f32,
        dims_out: *mut u32,
    ) -> lattice_error;
    pub fn lattice_local_embed_info(
        model: *const c_char,
        pull_if_missing: bool,
        dims_out: *mut u32,
        backend_out: *mut *mut c_char,
        path_out: *mut *mut c_char,
    ) -> lattice_error;
    pub fn lattice_local_rerank(
        query: *const c_char,
        query_len: usize,
        docs: *const *const c_char,
        doc_lens: *const usize,
        count: usize,
        model: *const c_char,
        scores_out: *mut f32,
    ) -> lattice_error;

    // Content-addressed blobs & zero-copy spans
    pub fn lattice_blob_put(
        txn: *mut lattice_txn,
        data: *const u8,
        len: usize,
        is_text: bool,
        span_out: *mut lattice_span,
    ) -> lattice_error;
    pub fn lattice_span_read(
        db: *mut lattice_database,
        txn: *mut lattice_txn,
        span: lattice_span,
        slice_offset: u32,
        max_len: u32,
        buf_out: *mut u8,
        bytes_read_out: *mut usize,
        is_text_out: *mut bool,
    ) -> lattice_error;
    pub fn lattice_blobs_gc(
        db: *mut lattice_database,
        chunks_compacted_out: *mut u64,
        bytes_reclaimed_out: *mut u64,
    ) -> lattice_error;

    // Observability, CLI, version, error string
    pub fn lattice_database_metrics_json(
        db: *mut lattice_database,
        json_out: *mut *mut c_char,
        len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_database_metrics_prometheus(
        db: *mut lattice_database,
        text_out: *mut *mut c_char,
        len_out: *mut usize,
    ) -> lattice_error;
    pub fn lattice_version() -> *const c_char;
    pub fn lattice_error_message(code: lattice_error) -> *const c_char;
    pub fn lattice_cli_run(argc: c_int, argv: *const *const c_char) -> c_int;
}
