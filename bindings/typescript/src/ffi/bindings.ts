/**
 * FFI function bindings to liblattice C API.
 *
 * These are low-level bindings that directly map to the C functions.
 * Use the wrapper in index.ts for a more ergonomic interface.
 */

import koffi from 'koffi';
import { ensureKoffiStackConfig, getLibrary } from './library';

ensureKoffiStackConfig();

function defineNamedType<T>(name: string, factory: () => T): T {
  try {
    return factory();
  } catch (err) {
    const message = typeof err === 'object' && err !== null && 'message' in err
      ? String((err as { message: unknown }).message)
      : String(err);
    if (message.includes('Duplicate type name')) {
      return koffi.resolve(name) as unknown as T;
    }
    throw err;
  }
}

function defineStructBody<T>(name: string, ref: T, factory: () => void): T {
  try {
    factory();
  } catch (err) {
    const message = typeof err === 'object' && err !== null && 'message' in err
      ? String((err as { message: unknown }).message)
      : String(err);
    if (!message.includes('Cannot redefine non-opaque type')) {
      throw err;
    }
  }
  return ref;
}

// Define opaque types for handles
const LatticeDatabase = defineNamedType('lattice_database', () => koffi.opaque('lattice_database'));
const LatticeTxn = defineNamedType('lattice_txn', () => koffi.opaque('lattice_txn'));
const LatticeQuery = defineNamedType('lattice_query', () => koffi.opaque('lattice_query'));
const LatticeResult = defineNamedType('lattice_result', () => koffi.opaque('lattice_result'));
const LatticeVectorResult = defineNamedType('lattice_vector_result', () => koffi.opaque('lattice_vector_result'));
const LatticeFtsResult = defineNamedType('lattice_fts_result', () => koffi.opaque('lattice_fts_result'));
const LatticeEdgeResult = defineNamedType('lattice_edge_result', () => koffi.opaque('lattice_edge_result'));
const LatticeStreamBatch = defineNamedType('lattice_stream_batch', () => koffi.opaque('lattice_stream_batch'));
const LatticeEmbeddingClient = defineNamedType(
  'lattice_embedding_client',
  () => koffi.opaque('lattice_embedding_client')
);
const LatticePackedResult = defineNamedType(
  'lattice_packed_result',
  () => koffi.opaque('lattice_packed_result')
);
const LatticePprResult = defineNamedType(
  'lattice_ppr_result',
  () => koffi.opaque('lattice_ppr_result')
);
const LatticeContextResult = defineNamedType(
  'lattice_context_result',
  () => koffi.opaque('lattice_context_result')
);

const LatticeFtsIndexOptions = defineNamedType(
  'lattice_fts_index_options',
  () => koffi.struct('lattice_fts_index_options', {
    use_stemming: 'bool',
    split_identifiers: 'bool',
    trigrams: 'bool',
    remove_stop_words: 'bool',
    remove_accents: 'bool',
  })
);

const LatticeContextOptions = defineNamedType(
  'lattice_context_options',
  () => koffi.struct('lattice_context_options', {
    query_text: 'const uint8_t*',
    query_text_len: 'uintptr_t',
    fts_label: 'const char*',
    fts_property: 'const char*',
    query_vector: 'const float*',
    query_vector_dims: 'uint32',
    vector_label: 'const char*',
    vector_property: 'const char*',
    seed_node_ids: 'const uint64_t*',
    seed_count: 'uintptr_t',
    damping: 'double',
    epsilon: 'double',
    max_hops: 'uint16',
    max_nodes: 'uint32',
    max_tokens: 'uint32',
    penalize_hubs: 'bool',
    use_hash_embed: 'bool',
    active_only: 'bool',
    has_as_of_ms: 'bool',
    as_of_ms: 'int64',
  })
);

const LatticeContextOptionsV2 = defineNamedType(
  'lattice_context_options_v2',
  () => koffi.struct('lattice_context_options_v2', {
    struct_size: 'uintptr_t',
    query_text: 'const uint8_t*',
    query_text_len: 'uintptr_t',
    fts_label: 'const char*',
    fts_property: 'const char*',
    query_vector: 'const float*',
    query_vector_dims: 'uint32',
    vector_label: 'const char*',
    vector_property: 'const char*',
    seed_node_ids: 'const uint64_t*',
    seed_count: 'uintptr_t',
    damping: 'double',
    epsilon: 'double',
    max_hops: 'uint16',
    max_nodes: 'uint32',
    max_tokens: 'uint32',
    penalize_hubs: 'bool',
    use_hash_embed: 'bool',
    active_only: 'bool',
    has_as_of_ms: 'bool',
    as_of_ms: 'int64',
    recency_half_life_ms: 'uint64',
    has_reference_time_ms: 'bool',
    reference_time_ms: 'int64',
    recency_property: 'const char*',
    importance_property: 'const char*',
    importance_weight: 'double',
  })
);

const LatticeContextOptionsV3 = defineNamedType(
  'lattice_context_options_v3',
  () => koffi.struct('lattice_context_options_v3', {
    struct_size: 'uintptr_t',
    query_text: 'const uint8_t*',
    query_text_len: 'uintptr_t',
    fts_label: 'const char*',
    fts_property: 'const char*',
    query_vector: 'const float*',
    query_vector_dims: 'uint32',
    vector_label: 'const char*',
    vector_property: 'const char*',
    seed_node_ids: 'const uint64_t*',
    seed_count: 'uintptr_t',
    damping: 'double',
    epsilon: 'double',
    max_hops: 'uint16',
    max_nodes: 'uint32',
    max_tokens: 'uint32',
    penalize_hubs: 'bool',
    use_hash_embed: 'bool',
    active_only: 'bool',
    has_as_of_ms: 'bool',
    as_of_ms: 'int64',
    recency_half_life_ms: 'uint64',
    has_reference_time_ms: 'bool',
    reference_time_ms: 'int64',
    recency_property: 'const char*',
    importance_property: 'const char*',
    importance_weight: 'double',
    use_local_embed: 'bool',
    embed_model: 'const char*',
    use_local_rerank: 'bool',
    rerank_model: 'const char*',
    rerank_property: 'const char*',
  })
);

const LatticeResolveEntityOptions = defineNamedType(
  'lattice_resolve_entity_options',
  () => koffi.struct('lattice_resolve_entity_options', {
    struct_size: 'uintptr_t',
    label: 'const char*',
    name: 'const uint8_t*',
    name_len: 'uintptr_t',
    name_property: 'const char*',
    aliases_property: 'const char*',
    vector_property: 'const char*',
    query_vector: 'const float*',
    query_vector_dims: 'uint32',
    max_edit_distance: 'uint32',
    max_vector_distance: 'float',
    disable_fuzzy: 'bool',
    use_hash_embed: 'bool',
    create_if_missing: 'bool',
    record_alias: 'bool',
  })
);

const LatticeResolveEntityResult = defineNamedType(
  'lattice_resolve_entity_result',
  () => koffi.struct('lattice_resolve_entity_result', {
    found: 'bool',
    created: 'bool',
    node_id: 'uint64',
    match_kind: 'int',
    confidence: 'double',
  })
);

const LatticeIndexOptions = defineNamedType(
  'lattice_index_options',
  () => koffi.struct('lattice_index_options', {
    struct_size: 'uintptr_t',
    max_file_bytes: 'uintptr_t',
    chunk_max_chars: 'uintptr_t',
    embed_model: 'const char*',
    hash_embed_dims: 'uint16',
    disable_prune_deleted: 'bool',
    disable_gitignore: 'bool',
    use_hash_embed: 'bool',
    use_local_embed: 'bool',
  })
);

const LatticeIndexStats = defineNamedType(
  'lattice_index_stats',
  () => koffi.struct('lattice_index_stats', {
    files_scanned: 'uint64',
    files_added: 'uint64',
    files_updated: 'uint64',
    files_unchanged: 'uint64',
    files_deleted: 'uint64',
    files_skipped: 'uint64',
    sections_created: 'uint64',
    symbols_created: 'uint64',
    links_created: 'uint64',
    embeddings_computed: 'uint64',
    duration_ns: 'uint64',
  })
);

const LatticeHierarchyOptions = defineNamedType(
  'lattice_hierarchy_options',
  () => koffi.struct('lattice_hierarchy_options', {
    struct_size: 'uintptr_t',
    levels: 'uint8',
    base_resolution: 'double',
    resolution_scale: 'double',
    label: 'const char*',
    relationship_type: 'const char*',
    summary_max_entities: 'uint32',
    disable_incremental: 'bool',
  })
);

const LatticeHierarchyStats = defineNamedType(
  'lattice_hierarchy_stats',
  () => koffi.struct('lattice_hierarchy_stats', {
    levels_built: 'uint32',
    communities_created: 'uint32',
    communities_updated: 'uint32',
    communities_unchanged: 'uint32',
    communities_removed: 'uint32',
    modularity: 'double',
  })
);

const LatticeSnapshotDeltaInfo = defineNamedType(
  'lattice_snapshot_delta_info',
  () => koffi.struct('lattice_snapshot_delta_info', {
    is_encrypted: 'bool',
    is_bootstrap: 'bool',
    header_size: 'uint32',
    block_size: 'uint32',
    base_blocks: 'uint32',
    target_blocks: 'uint32',
    changed_blocks: 'uint32',
    unchanged_blocks: 'uint32',
    db_id: koffi.array('uint8_t', 16),
    delta_bytes: 'uint64',
    target_file_bytes: 'uint64',
    expected_target_crc32c: 'uint32',
    delta_crc32c: 'uint32',
    savings_ratio: 'double',
  })
);

// Define struct for embedding config
const LatticeEmbeddingConfig = defineNamedType('lattice_embedding_config', () => koffi.struct('lattice_embedding_config', {
  endpoint: 'const char*',
  model: 'const char*',
  api_format: 'int',
  api_key: 'const char*',
  timeout_ms: 'uint32',
}));

// Define struct for batch insert
const LatticeNodeWithVector = defineNamedType('lattice_node_with_vector', () => koffi.struct('lattice_node_with_vector', {
  label: 'const char*',
  vector: 'const float*',
  dimensions: 'uint32',
}));

// Define struct for open options
const LatticeOpenOptions = defineNamedType('lattice_open_options', () => koffi.struct('lattice_open_options', {
  create: 'bool',
  read_only: 'bool',
  cache_size_mb: 'uint32',
  page_size: 'uint32',
  enable_vector: 'bool',
  vector_dimensions: 'uint16',
}));

const LatticeOpenOptionsV2 = defineNamedType('lattice_open_options_v2', () => koffi.struct('lattice_open_options_v2', {
  struct_size: 'uintptr_t',
  create: 'bool',
  read_only: 'bool',
  cache_size_mb: 'uint32',
  page_size: 'uint32',
  enable_vector: 'bool',
  vector_dimensions: 'uint16',
  enable_wal: 'bool',
}));

const LatticeOpenOptionsV3 = defineNamedType('lattice_open_options_v3', () => koffi.struct('lattice_open_options_v3', {
  struct_size: 'uintptr_t',
  create: 'bool',
  read_only: 'bool',
  cache_size_mb: 'uint32',
  page_size: 'uint32',
  enable_vector: 'bool',
  vector_dimensions: 'uint16',
  enable_wal: 'bool',
  enable_adjacency_cache: 'bool',
}));

const LatticeOpenOptionsV4 = defineNamedType('lattice_open_options_v4', () => koffi.struct('lattice_open_options_v4', {
  struct_size: 'uintptr_t',
  create: 'bool',
  read_only: 'bool',
  cache_size_mb: 'uint32',
  page_size: 'uint32',
  enable_vector: 'bool',
  vector_dimensions: 'uint16',
  enable_wal: 'bool',
  enable_adjacency_cache: 'bool',
  lock: 'bool',
}));

const LatticeOpenOptionsV5 = defineNamedType('lattice_open_options_v5', () => koffi.struct('lattice_open_options_v5', {
  struct_size: 'uintptr_t',
  create: 'bool',
  read_only: 'bool',
  cache_size_mb: 'uint32',
  page_size: 'uint32',
  enable_vector: 'bool',
  vector_dimensions: 'uint16',
  enable_wal: 'bool',
  enable_adjacency_cache: 'bool',
  lock: 'bool',
  sync_mode: 'uint8',
  full_fsync: 'uint8',
  vector_metric: 'uint8',
  vector_m: 'uint16',
  vector_ef_construction: 'uint16',
  changefeed_retention: 'uint8',
  changefeed_retention_value: 'uint64',
}));

const LatticeOpenOptionsV6 = defineNamedType('lattice_open_options_v6', () => koffi.struct('lattice_open_options_v6', {
  struct_size: 'uintptr_t',
  create: 'bool',
  read_only: 'bool',
  cache_size_mb: 'uint32',
  page_size: 'uint32',
  enable_vector: 'bool',
  vector_dimensions: 'uint16',
  enable_wal: 'bool',
  enable_adjacency_cache: 'bool',
  lock: 'bool',
  sync_mode: 'uint8',
  full_fsync: 'uint8',
  vector_metric: 'uint8',
  vector_m: 'uint16',
  vector_ef_construction: 'uint16',
  changefeed_retention: 'uint8',
  changefeed_retention_value: 'uint64',
  vector_quantization: 'uint8',
}));

const LatticeNodeVectorIndexOptions = defineNamedType('lattice_node_vector_index_options', () => koffi.struct('lattice_node_vector_index_options', {
  dimensions: 'uint16',
  metric: 'uint8',
  quantization: 'uint8',
  m: 'uint16',
  ef_construction: 'uint16',
}));

const LatticeCheckpointStats = defineNamedType('lattice_checkpoint_stats', () => koffi.struct('lattice_checkpoint_stats', {
  pages_flushed: 'uint32',
  duration_ns: 'uint64',
  checkpoint_lsn: 'uint64',
  wal_truncated: 'bool',
}));

const LatticeBackupStats = defineNamedType('lattice_backup_stats', () => koffi.struct('lattice_backup_stats', {
  bytes_copied: 'uint64',
  pages_copied: 'uint32',
  pages_flushed: 'uint32',
  duration_ns: 'uint64',
}));

const LatticeMergeStats = defineNamedType('lattice_merge_stats', () => koffi.struct('lattice_merge_stats', {
  nodes_added: 'uint64',
  nodes_modified: 'uint64',
  nodes_deleted: 'uint64',
  edges_added: 'uint64',
  edges_modified: 'uint64',
  edges_deleted: 'uint64',
}));

// Define struct for string in value union
const LatticeStringValue = defineNamedType('lattice_string_value', () => koffi.struct('lattice_string_value', {
  ptr: 'void*',
  len: 'uintptr_t', // size_t
}));

// Define struct for bytes in value union
const LatticeBytesValue = defineNamedType('lattice_bytes_value', () => koffi.struct('lattice_bytes_value', {
  ptr: 'const uint8_t*',
  len: 'uintptr_t', // size_t
}));

// Define struct for vector in value union
const LatticeVectorValue = defineNamedType('lattice_vector_value', () => koffi.struct('lattice_vector_value', {
  ptr: 'const float*',
  dimensions: 'uint32',
}));

// Define struct for 16-byte span in value union
const LatticeSpan = defineNamedType('lattice_span', () => koffi.struct('lattice_span', {
  blob_id: 'uint64',
  offset: 'uint32',
  length: 'uint32',
}));

// Forward declarations for recursive nested value types
const LatticeValue = defineNamedType('lattice_value', () => koffi.opaque('lattice_value'));
const LatticeMapEntry = defineNamedType('lattice_map_entry', () => koffi.opaque('lattice_map_entry'));

// Recursive list/map containers for nested values
const LatticeList = defineNamedType('lattice_list', () => koffi.struct('lattice_list', {
  items: koffi.pointer(LatticeValue),
  len: 'uintptr_t',
}));

const LatticeMap = defineNamedType('lattice_map', () => koffi.struct('lattice_map', {
  entries: koffi.pointer(LatticeMapEntry),
  len: 'uintptr_t',
}));

// Define the value union data
const LatticeValueData = defineNamedType('lattice_value_data', () => koffi.union('lattice_value_data', {
  bool_val: 'bool',
  int_val: 'int64',
  float_val: 'double',
  string_val: LatticeStringValue,
  bytes_val: LatticeBytesValue,
  vector_val: LatticeVectorValue,
  list_val: koffi.pointer(LatticeList),
  map_val: koffi.pointer(LatticeMap),
  span_val: LatticeSpan,
}));

// Define the full value struct
defineStructBody('lattice_value', LatticeValue, () => {
  koffi.struct(LatticeValue, {
    type: 'int',
    data: LatticeValueData,
  });
});

defineStructBody('lattice_map_entry', LatticeMapEntry, () => {
  koffi.struct(LatticeMapEntry, {
    key: 'void*',
    key_len: 'uintptr_t',
    value: LatticeValue,
  });
});

defineNamedType('lattice_query_param', () => koffi.struct('lattice_query_param', {
  name: 'const char*',
  value: LatticeValue,
}));

const LatticePropertyEntry = defineNamedType('lattice_property_entry', () =>
  koffi.struct('lattice_property_entry', {
    key: 'const char*',
    value: LatticeValue,
  })
);

defineNamedType('lattice_node_spec', () =>
  koffi.struct('lattice_node_spec', {
    labels: koffi.pointer('const char*'),
    label_count: 'uint32',
    properties: koffi.pointer(LatticePropertyEntry),
    property_count: 'uint32',
  })
);

defineNamedType('lattice_edge_spec', () =>
  koffi.struct('lattice_edge_spec', {
    source: 'uint64',
    target: 'uint64',
    edge_type: 'const char*',
    properties: koffi.pointer(LatticePropertyEntry),
    property_count: 'uint32',
  })
);

const LatticeContextOptionsV4 = defineNamedType(
  'lattice_context_options_v4',
  () => koffi.struct('lattice_context_options_v4', {
    struct_size: 'uintptr_t',
    query_text: 'const uint8_t*',
    query_text_len: 'uintptr_t',
    fts_label: 'const char*',
    fts_property: 'const char*',
    query_vector: 'const float*',
    query_vector_dims: 'uint32',
    vector_label: 'const char*',
    vector_property: 'const char*',
    seed_node_ids: 'const uint64_t*',
    seed_count: 'uintptr_t',
    damping: 'double',
    epsilon: 'double',
    max_hops: 'uint16',
    max_nodes: 'uint32',
    max_tokens: 'uint32',
    penalize_hubs: 'bool',
    use_hash_embed: 'bool',
    active_only: 'bool',
    has_as_of_ms: 'bool',
    as_of_ms: 'int64',
    recency_half_life_ms: 'uint64',
    has_reference_time_ms: 'bool',
    reference_time_ms: 'int64',
    recency_property: 'const char*',
    importance_property: 'const char*',
    importance_weight: 'double',
    use_local_embed: 'bool',
    embed_model: 'const char*',
    use_local_rerank: 'bool',
    rerank_model: 'const char*',
    rerank_property: 'const char*',
    has_window_start: 'bool',
    window_start_ms: 'int64',
    has_window_end: 'bool',
    window_end_ms: 'int64',
    window_strict: 'bool',
    filter_property: 'const char*',
    filter_value: LatticeValue,
  })
);

const LatticeTemporalEdgeOptions = defineNamedType(
  'lattice_temporal_edge_options',
  () => koffi.struct('lattice_temporal_edge_options', {
    struct_size: 'uintptr_t',
    source_id: 'uint64',
    target_id: 'uint64',
    edge_type: 'const char*',
    valid_from_ms: 'int64',
    properties: koffi.pointer(LatticePropertyEntry),
    property_count: 'uint32',
    disable_supersede_active: 'bool',
    disable_coalesce_same_target: 'bool',
    valid_from_key: 'const char*',
    valid_to_key: 'const char*',
  })
);

const LatticeForgetClosureOptions = defineNamedType(
  'lattice_forget_closure_options',
  () => koffi.struct('lattice_forget_closure_options', {
    struct_size: 'uintptr_t',
    mode: 'int',
    child_edge_types: koffi.pointer('const char*'),
    child_edge_type_count: 'uintptr_t',
    use_custom_child_edge_types: 'bool',
    provenance_edge_types: koffi.pointer('const char*'),
    provenance_edge_type_count: 'uintptr_t',
    use_custom_provenance_edge_types: 'bool',
    preserve_property: 'const char*',
    remove_labels: koffi.pointer('const char*'),
    remove_label_count: 'uintptr_t',
    has_timestamp_ms: 'bool',
    timestamp_ms: 'int64',
  })
);

export interface LatticeBindings {
  // Database operations
  lattice_open: (
    path: string,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_open_v2?: (
    path: string,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_open_v3?: (
    path: string,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_open_v4?: (
    path: string,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_open_v5?: (
    path: string,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_open_v6?: (
    path: string,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_open_encrypted?: (
    path: string,
    encryption_key: Uint8Array,
    key_len: number,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_open_encrypted_v6?: (
    path: string,
    encryption_key: Uint8Array,
    key_len: number,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_serialize?: (
    db: unknown,
    bytes_out: unknown[],
    len_out: number[]
  ) => number;
  lattice_changefeed_status?: (
    db: unknown,
    retention_out: Buffer,
    retention_value_out: Buffer,
    oldest_sequence_out: Buffer,
    last_sequence_out: Buffer
  ) => number;
  lattice_changefeed_trim?: (db: unknown, removed_out: Buffer) => number;
  lattice_deserialize?: (
    bytes: Uint8Array,
    len: number,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_deserialize_borrowed?: (
    bytes: Uint8Array,
    len: number,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_deserialize_v5?: (
    bytes: Uint8Array,
    len: number,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_deserialize_borrowed_v5?: (
    bytes: Uint8Array,
    len: number,
    options: unknown,
    db_out: unknown[]
  ) => number;
  lattice_free_bytes?: (bytes: unknown, len: number) => void;
  lattice_close: (db: unknown) => number;
  lattice_checkpoint?: (db: unknown, mode: number, stats_out: Buffer | null) => number;
  lattice_set_auto_checkpoint?: (
    db: unknown,
    max_wal_frames: bigint,
    min_interval_ms: bigint
  ) => number;
  lattice_database_backup?: ((
    db: unknown,
    dest_path: string,
    stats_out: Buffer | null
  ) => number) & {
    async: (
      db: unknown,
      dest_path: string,
      stats_out: Buffer | null,
      callback: (err: unknown, result: number) => void
    ) => void;
  };
  lattice_database_fork?: (db: unknown, fork_out: unknown[]) => number;
  lattice_database_diff_json?: (
    branch_db: unknown,
    base_db: unknown,
    json_out: unknown[],
    len_out: number[]
  ) => number;
  lattice_database_merge_fork?: (
    target_db: unknown,
    fork_db: unknown,
    stats_out: Buffer | null
  ) => number;
  lattice_database_metrics_json?: (
    db: unknown,
    json_out: unknown[],
    len_out: number[]
  ) => number;
  lattice_database_metrics_prometheus?: (
    db: unknown,
    text_out: unknown[],
    len_out: number[]
  ) => number;
  lattice_database_metrics_reset?: (db: unknown) => number;
  lattice_database_set_slow_query_threshold_us?: (
    db: unknown,
    threshold_us: bigint
  ) => number;
  lattice_database_clear_slow_queries?: (db: unknown) => number;

  // Transaction operations
  lattice_begin: (
    db: unknown,
    mode: number,
    txn_out: unknown[]
  ) => number;
  lattice_commit: (txn: unknown) => number;
  lattice_rollback: (txn: unknown) => number;

  // Node operations
  lattice_node_create: (
    txn: unknown,
    label: string | null,
    node_out: Buffer
  ) => number;
  lattice_node_add_label: (
    txn: unknown,
    node_id: bigint,
    label: string
  ) => number;
  lattice_node_remove_label: (
    txn: unknown,
    node_id: bigint,
    label: string
  ) => number;
  lattice_node_delete: (txn: unknown, node_id: bigint) => number;
  lattice_node_detach_delete?: (txn: unknown, node_id: bigint) => number;
  lattice_node_exists: (
    txn: unknown,
    node_id: bigint,
    exists_out: Buffer
  ) => number;
  lattice_node_get_labels: (
    txn: unknown,
    node_id: bigint,
    labels_out: unknown[]
  ) => number;
  lattice_get_nodes_by_label: (
    db: unknown,
    label: string | null,
    label_len: number,
    node_ids_out: unknown[],
    count_out: number[]
  ) => number;
  lattice_get_nodes_by_label_txn: (
    txn: unknown,
    label: string | null,
    label_len: number,
    node_ids_out: unknown[],
    count_out: number[]
  ) => number;
  lattice_node_property_index_create: (
    db: unknown,
    label: string,
    property: string
  ) => number;
  lattice_node_property_index_drop: (
    db: unknown,
    label: string,
    property: string
  ) => number;
  lattice_nodes_find_by_label_property: (
    txn: unknown,
    label: string,
    property: string,
    value: unknown,
    limit: number,
    node_ids_out: unknown[],
    count_out: number[]
  ) => number;
  lattice_edge_property_index_create: (
    db: unknown,
    edge_type: string,
    property: string
  ) => number;
  lattice_edge_property_index_drop: (
    db: unknown,
    edge_type: string,
    property: string
  ) => number;
  lattice_edges_find_by_type_property: (
    txn: unknown,
    edge_type: string,
    property: string,
    value: unknown,
    limit: number,
    edge_ids_out: unknown[],
    count_out: number[]
  ) => number;
  lattice_free_node_ids: (node_ids: unknown, count: number) => void;
  lattice_free_edge_ids: (edge_ids: unknown, count: number) => void;
  lattice_free_string: (str: unknown) => void;
  lattice_value_free: (value: unknown) => void;
  lattice_node_set_property: (
    txn: unknown,
    node_id: bigint,
    key: string,
    value: unknown
  ) => number;
  lattice_node_get_property: (
    txn: unknown,
    node_id: bigint,
    key: string,
    value_out: unknown
  ) => number;
  lattice_node_get_properties?: (txn: unknown, node_id: bigint, value_out: unknown) => number;
  lattice_stream_publish: (
    txn: unknown,
    stream: Buffer,
    stream_len: number,
    kind: Buffer | null,
    kind_len: number,
    payload: unknown
  ) => number;
  lattice_stream_publish_get_sequence: (
    txn: unknown,
    stream: Buffer,
    stream_len: number,
    kind: Buffer | null,
    kind_len: number,
    payload: unknown,
    sequence_out: Buffer
  ) => number;
  lattice_stream_read: ((
    db: unknown,
    stream: Buffer,
    stream_len: number,
    after_sequence: bigint,
    limit: number,
    timeout_ms: number,
    batch_out: unknown[]
  ) => number) & {
    async: (
      db: unknown,
      stream: Buffer,
      stream_len: number,
      after_sequence: bigint,
      limit: number,
      timeout_ms: number,
      batch_out: unknown[],
      callback: (err: unknown, result: number) => void
    ) => void;
  };
  lattice_stream_batch_count: (batch: unknown) => number;
  lattice_stream_batch_get: (
    batch: unknown,
    index: number,
    sequence_out: Buffer,
    kind_out: unknown[],
    kind_len_out: number[],
    payload_out: unknown[]
  ) => number;
  lattice_stream_batch_free: (batch: unknown) => void;
  lattice_stream_get_offset: (
    db: unknown,
    stream: Buffer,
    stream_len: number,
    consumer: Buffer,
    consumer_len: number,
    exists_out: Buffer,
    sequence_out: Buffer
  ) => number;
  lattice_stream_set_offset: (
    txn: unknown,
    stream: Buffer,
    stream_len: number,
    consumer: Buffer,
    consumer_len: number,
    sequence: bigint
  ) => number;
  lattice_stream_trim: (
    txn: unknown,
    stream: Buffer,
    stream_len: number,
    through_sequence: bigint
  ) => number;
  lattice_node_set_vector: (
    txn: unknown,
    node_id: bigint,
    key: string,
    vector: Float32Array,
    dimensions: number
  ) => number;
  lattice_node_get_vector?: (
    txn: unknown,
    node_id: bigint,
    key: string,
    vector_out: unknown[],
    dimensions_out: Buffer
  ) => number;
  lattice_free_vector?: (vector: unknown, dimensions: number) => void;
  lattice_node_remove_vector?: (txn: unknown, node_id: bigint, key: string) => number;
  lattice_node_has_vector?: (
    txn: unknown,
    node_id: bigint,
    key: string,
    has_vector_out: Buffer
  ) => number;
  lattice_node_upsert_by_key?: (
    txn: unknown,
    label: string,
    key_property: string,
    key_value: unknown,
    properties: unknown,
    property_count: number,
    node_id_out: Buffer,
    created_out: Buffer
  ) => number;
  lattice_edge_assert_temporal?: (
    txn: unknown,
    options: unknown,
    edge_id_out: Buffer,
    superseded_count_out: Buffer
  ) => number;
  lattice_forget_closure?: (
    txn: unknown,
    root_ids: Buffer | null,
    root_count: number,
    options: unknown,
    roots_processed_out: Buffer,
    derived_affected_out: Buffer
  ) => number;
  lattice_batch_insert: (
    txn: unknown,
    nodes: unknown,
    count: number,
    node_ids_out: Buffer,
    count_out: Buffer
  ) => number;
  lattice_batch_insert_nodes?: (
    txn: unknown,
    nodes: unknown,
    count: number,
    node_ids_out: Buffer,
    count_out: Buffer
  ) => number;
  lattice_batch_insert_edges?: (
    txn: unknown,
    edges: unknown,
    count: number,
    edge_ids_out: Buffer,
    count_out: Buffer
  ) => number;

  // Vector search operations
  lattice_vector_search: (
    db: unknown,
    vector: Float32Array,
    dimensions: number,
    k: number,
    ef_search: number,
    result_out: unknown[]
  ) => number;
  lattice_vector_search_txn: (
    txn: unknown,
    vector: Float32Array,
    dimensions: number,
    k: number,
    ef_search: number,
    result_out: unknown[]
  ) => number;
  lattice_node_vector_index_create?: (
    db: unknown,
    label: string,
    property: string,
    dimensions: number,
    metric: number,
    m: number,
    ef_construction: number
  ) => number;
  lattice_node_vector_index_create_with_options?: (
    db: unknown,
    label: string,
    property: string,
    options: unknown
  ) => number;
  lattice_node_vector_index_drop?: (
    db: unknown,
    label: string,
    property: string
  ) => number;
  lattice_node_vector_index_exists?: (
    db: unknown,
    label: string,
    property: string,
    exists_out: Buffer
  ) => number;
  lattice_vector_search_index?: (
    db: unknown,
    label: string,
    property: string,
    vector: Float32Array,
    dimensions: number,
    k: number,
    ef_search: number,
    result_out: unknown[]
  ) => number;
  lattice_vector_search_index_txn?: (
    txn: unknown,
    label: string,
    property: string,
    vector: Float32Array,
    dimensions: number,
    k: number,
    ef_search: number,
    result_out: unknown[]
  ) => number;
  lattice_vector_search_filtered?: (
    db: unknown,
    label: string | null,
    vector_property: string | null,
    vector: Float32Array,
    dimensions: number,
    k: number,
    ef_search: number,
    filter_property: string,
    filter_value: unknown,
    result_out: unknown[]
  ) => number;
  lattice_vector_search_filtered_txn?: (
    txn: unknown,
    label: string | null,
    vector_property: string | null,
    vector: Float32Array,
    dimensions: number,
    k: number,
    ef_search: number,
    filter_property: string,
    filter_value: unknown,
    result_out: unknown[]
  ) => number;
  lattice_vector_result_count: (result: unknown) => number;
  lattice_vector_result_get: (
    result: unknown,
    index: number,
    node_id_out: Buffer,
    distance_out: Buffer
  ) => number;
  lattice_vector_result_free: (result: unknown) => void;

  // Full-text search operations
  lattice_fts_search: (
    db: unknown,
    label: string,
    property: string,
    query: string,
    query_len: number,
    limit: number,
    result_out: unknown[]
  ) => number;
  lattice_fts_search_txn: (
    txn: unknown,
    label: string,
    property: string,
    query: string,
    query_len: number,
    limit: number,
    result_out: unknown[]
  ) => number;
  lattice_fts_search_fuzzy: (
    db: unknown,
    label: string,
    property: string,
    query: string,
    query_len: number,
    limit: number,
    max_distance: number,
    min_term_length: number,
    result_out: unknown[]
  ) => number;
  lattice_fts_search_fuzzy_txn: (
    txn: unknown,
    label: string,
    property: string,
    query: string,
    query_len: number,
    limit: number,
    max_distance: number,
    min_term_length: number,
    result_out: unknown[]
  ) => number;
  lattice_fts_search_filtered?: (
    db: unknown,
    label: string,
    property: string,
    query: string,
    limit: number,
    filter_property: string,
    filter_value: unknown,
    result_out: unknown[]
  ) => number;
  lattice_fts_search_filtered_txn?: (
    txn: unknown,
    label: string,
    property: string,
    query: string,
    limit: number,
    filter_property: string,
    filter_value: unknown,
    result_out: unknown[]
  ) => number;
  lattice_node_fts_index_create: (
    db: unknown,
    label: string,
    property: string
  ) => number;
  lattice_node_fts_index_create_with_options?: (
    db: unknown,
    label: string,
    property: string,
    options: {
      use_stemming: boolean;
      split_identifiers: boolean;
      trigrams: boolean;
      remove_stop_words: boolean;
      remove_accents: boolean;
    }
  ) => number;
  lattice_node_fts_index_drop: (
    db: unknown,
    label: string,
    property: string
  ) => number;
  lattice_node_fts_index_exists: (
    db: unknown,
    label: string,
    property: string,
    exists_out: Buffer
  ) => number;
  lattice_edge_fts_index_create: (
    db: unknown,
    edge_type: string,
    property: string
  ) => number;
  lattice_edge_fts_index_create_with_options?: (
    db: unknown,
    edge_type: string,
    property: string,
    options: {
      use_stemming: boolean;
      split_identifiers: boolean;
      trigrams: boolean;
      remove_stop_words: boolean;
      remove_accents: boolean;
    }
  ) => number;
  lattice_edge_fts_index_drop: (
    db: unknown,
    edge_type: string,
    property: string
  ) => number;
  lattice_edge_fts_index_exists: (
    db: unknown,
    edge_type: string,
    property: string,
    exists_out: Buffer
  ) => number;
  lattice_fts_result_count: (result: unknown) => number;
  lattice_fts_result_get: (
    result: unknown,
    index: number,
    node_id_out: Buffer,
    score_out: Buffer
  ) => number;
  lattice_fts_result_free: (result: unknown) => void;

  // Edge operations
  lattice_edge_create: (
    txn: unknown,
    source: bigint,
    target: bigint,
    edge_type: string,
    edge_out: Buffer
  ) => number;
  lattice_edge_delete: (
    txn: unknown,
    source: bigint,
    target: bigint,
    edge_type: string
  ) => number;
  lattice_edge_set_property: (
    txn: unknown,
    edge_id: bigint,
    key: string,
    value: unknown
  ) => number;
  lattice_edge_get_property: (
    txn: unknown,
    edge_id: bigint,
    key: string,
    value_out: unknown
  ) => number;
  lattice_edge_get_properties?: (txn: unknown, edge_id: bigint, value_out: unknown) => number;
  lattice_edge_remove_property: (
    txn: unknown,
    edge_id: bigint,
    key: string
  ) => number;
  lattice_edge_get_outgoing: (
    txn: unknown,
    node_id: bigint,
    result_out: unknown[]
  ) => number;
  lattice_edge_get_incoming: (
    txn: unknown,
    node_id: bigint,
    result_out: unknown[]
  ) => number;
  lattice_edge_get_outgoing_by_type: (
    txn: unknown,
    node_id: bigint,
    edge_type: string,
    limit: number,
    result_out: unknown[]
  ) => number;
  lattice_edge_get_incoming_by_type: (
    txn: unknown,
    node_id: bigint,
    edge_type: string,
    limit: number,
    result_out: unknown[]
  ) => number;
  lattice_edge_result_count: (result: unknown) => number;
  lattice_edge_result_get_id: (
    result: unknown,
    index: number,
    edge_id_out: Buffer
  ) => number;
  lattice_edge_result_get: (
    result: unknown,
    index: number,
    source_out: Buffer,
    target_out: Buffer,
    edge_type_out: unknown[],
    edge_type_len_out: Buffer
  ) => number;
  lattice_edge_result_free: (result: unknown) => void;

  // Query operations
  lattice_query_prepare: (
    db: unknown,
    cypher: string,
    query_out: unknown[]
  ) => number;
  lattice_query_bind: (
    query: unknown,
    name: string,
    value: unknown
  ) => number;
  lattice_query_bind_vector: (
    query: unknown,
    name: string,
    vector: Float32Array,
    dimensions: number
  ) => number;
  lattice_query_execute: (
    query: unknown,
    txn: unknown,
    result_out: unknown[]
  ) => number;
  lattice_query_last_error_stage: (query: unknown) => number;
  lattice_query_last_error_message: (query: unknown) => string | null;
  lattice_query_last_error_code: (query: unknown) => string | null;
  lattice_query_writes: (query: unknown) => boolean;
  lattice_query_last_error_has_location: (query: unknown) => boolean;
  lattice_query_last_error_line: (query: unknown) => number;
  lattice_query_last_error_column: (query: unknown) => number;
  lattice_query_last_error_length: (query: unknown) => number;
  lattice_query_free: (query: unknown) => void;
  lattice_query_cache_clear: (db: unknown) => number;
  lattice_query_cache_stats: (
    db: unknown,
    entries_out: Buffer,
    hits_out: Buffer,
    misses_out: Buffer
  ) => number;

  // Result operations
  lattice_result_next: (result: unknown) => boolean;
  lattice_result_column_count: (result: unknown) => number;
  lattice_result_column_name: (result: unknown, index: number) => string;
  lattice_result_get: (
    result: unknown,
    index: number,
    value_out: unknown
  ) => number;
  lattice_result_free: (result: unknown) => void;

  // Packed batch query operations
  lattice_query_execute_packed?: ((
    query: unknown,
    txn: unknown,
    result_out: unknown[]
  ) => number) & {
    async: (
      query: unknown,
      txn: unknown,
      result_out: unknown[],
      callback: (err: unknown, result: number) => void
    ) => void;
  };
  lattice_database_query_packed?: ((
    db: unknown,
    cypher: Buffer,
    cypher_len: number,
    params: unknown,
    param_count: number,
    result_out: unknown[]
  ) => number) & {
    async: (
      db: unknown,
      cypher: Buffer,
      cypher_len: number,
      params: unknown,
      param_count: number,
      result_out: unknown[],
      callback: (err: unknown, result: number) => void
    ) => void;
  };
  lattice_packed_result_data?: (
    result: unknown,
    data_out: unknown[],
    len_out: number[]
  ) => number;
  lattice_packed_result_error_stage?: (result: unknown) => number;
  lattice_packed_result_error_message?: (result: unknown) => string | null;
  lattice_packed_result_error_code?: (result: unknown) => string | null;
  lattice_packed_result_error_has_location?: (
    result: unknown,
    line_out: Buffer,
    column_out: Buffer,
    length_out: Buffer
  ) => boolean;
  lattice_packed_result_free?: (result: unknown) => void;

  // GraphRAG context retrieval & Personalized PageRank
  lattice_graph_ppr?: (
    db: unknown,
    seed_ids: Buffer | null,
    seed_weights: Float64Array | null,
    seed_count: number,
    damping: number,
    epsilon: number,
    max_hops: number,
    max_results: number,
    penalize_hubs: boolean,
    result_out: unknown[]
  ) => number;
  lattice_graph_ppr_txn?: (
    txn: unknown,
    seed_ids: Buffer | null,
    seed_weights: Float64Array | null,
    seed_count: number,
    damping: number,
    epsilon: number,
    max_hops: number,
    max_results: number,
    penalize_hubs: boolean,
    result_out: unknown[]
  ) => number;
  lattice_ppr_result_count?: (result: unknown) => number;
  lattice_ppr_result_get?: (
    result: unknown,
    index: number,
    node_id_out: Buffer,
    score_out: Buffer,
    hop_out: Buffer,
    is_seed_out: Buffer
  ) => number;
  lattice_ppr_result_free?: (result: unknown) => void;
  lattice_retrieve_context?: (
    db: unknown,
    options: unknown,
    result_out: unknown[]
  ) => number;
  lattice_retrieve_context_txn?: (
    txn: unknown,
    options: unknown,
    result_out: unknown[]
  ) => number;
  lattice_retrieve_context_v2?: (
    db: unknown,
    options: unknown,
    result_out: unknown[]
  ) => number;
  lattice_retrieve_context_txn_v2?: (
    txn: unknown,
    options: unknown,
    result_out: unknown[]
  ) => number;
  lattice_retrieve_context_v3?: (
    db: unknown,
    options: unknown,
    result_out: unknown[]
  ) => number;
  lattice_retrieve_context_txn_v3?: (
    txn: unknown,
    options: unknown,
    result_out: unknown[]
  ) => number;
  lattice_retrieve_context_v4?: (
    db: unknown,
    options: unknown,
    result_out: unknown[]
  ) => number;
  lattice_retrieve_context_txn_v4?: (
    txn: unknown,
    options: unknown,
    result_out: unknown[]
  ) => number;
  lattice_resolve_entity?: (
    txn: unknown,
    options: unknown,
    result_out: Record<string, unknown>
  ) => number;
  lattice_index_directory?: (
    db: unknown,
    dir_path: string,
    options: unknown,
    stats_out: Record<string, unknown>
  ) => number;
  lattice_refresh_hierarchy?: (
    db: unknown,
    options: unknown,
    stats_out: Record<string, unknown>
  ) => number;
  lattice_set_community_summary?: (
    db: unknown,
    community_node_id: bigint,
    summary: Uint8Array | null,
    summary_len: number
  ) => number;
  lattice_set_community_summary_txn?: (
    txn: unknown,
    community_node_id: bigint,
    summary: Uint8Array | null,
    summary_len: number
  ) => number;
  lattice_database_snapshot_manifest?: (
    db: unknown,
    manifest_out: unknown[],
    manifest_len_out: number[]
  ) => number;
  lattice_database_snapshot_diff?: (
    db: unknown,
    base_manifest: Uint8Array | null,
    base_manifest_len: number,
    delta_out: unknown[],
    delta_len_out: number[]
  ) => number;
  lattice_snapshot_manifest_bytes?: (
    db_bytes: Uint8Array | null,
    db_len: number,
    manifest_out: unknown[],
    manifest_len_out: number[]
  ) => number;
  lattice_snapshot_diff_bytes?: (
    base_manifest: Uint8Array | null,
    base_manifest_len: number,
    target_bytes: Uint8Array | null,
    target_len: number,
    delta_out: unknown[],
    delta_len_out: number[]
  ) => number;
  lattice_snapshot_apply_bytes?: (
    base_bytes: Uint8Array | null,
    base_len: number,
    delta_bytes: Uint8Array | null,
    delta_len: number,
    target_out: unknown[],
    target_len_out: number[]
  ) => number;
  lattice_snapshot_inspect_delta?: (
    delta_bytes: Uint8Array | null,
    delta_len: number,
    info_out: Record<string, unknown>
  ) => number;
  lattice_context_result_node_count?: (result: unknown) => number;
  lattice_context_result_get_node?: (
    result: unknown,
    index: number,
    node_id_out: Buffer,
    score_out: Buffer,
    hop_out: Buffer,
    is_seed_out: Buffer
  ) => number;
  lattice_context_result_edge_count?: (result: unknown) => number;
  lattice_context_result_get_edge?: (
    result: unknown,
    index: number,
    edge_id_out: Buffer,
    source_out: Buffer,
    target_out: Buffer,
    edge_type_out: unknown[],
    edge_type_len_out: Buffer
  ) => number;
  lattice_context_result_json?: (
    result: unknown,
    json_out: unknown[],
    len_out: Buffer
  ) => number;
  lattice_context_result_free?: (result: unknown) => void;

  // Embedding operations
  lattice_hash_embed: (
    text: string,
    text_len: number,
    dimensions: number,
    vector_out: unknown[],
    dims_out: Buffer
  ) => number;
  lattice_hash_embed_free: (vector: unknown, dimensions: number) => void;
  lattice_local_embed?: (
    text: string,
    text_len: number,
    model: string | null,
    vector_out: unknown[],
    dims_out: Buffer
  ) => number;
  lattice_local_embed_batch?: (
    texts: string[],
    text_lens: unknown,
    count: number,
    model: string | null,
    vectors_flat_out: unknown[],
    dims_out: Buffer
  ) => number;
  lattice_local_embed_info?: (
    model: string | null,
    pull_if_missing: boolean,
    dims_out: Buffer,
    backend_out: unknown[],
    path_out: unknown[]
  ) => number;
  lattice_local_rerank?: (
    query: Buffer,
    query_len: number,
    docs: string[],
    doc_lens: unknown,
    count: number,
    model: string | null,
    scores_out: Buffer
  ) => number;
  lattice_embedding_client_create: (
    config: unknown,
    client_out: unknown[]
  ) => number;
  lattice_embedding_client_embed: (
    client: unknown,
    text: string,
    text_len: number,
    vector_out: unknown[],
    dims_out: Buffer
  ) => number;
  lattice_embedding_client_free: (client: unknown) => void;

  // Content-addressed blobs & zero-copy spans
  lattice_blob_put?: (
    txn: unknown,
    data: Uint8Array | Buffer | null,
    len: number,
    is_text: boolean,
    span_out: Record<string, unknown>
  ) => number;
  lattice_span_read?: (
    db: unknown,
    txn: unknown,
    span: Record<string, unknown>,
    slice_offset: number,
    max_len: number,
    buf_out: Uint8Array | Buffer,
    bytes_read_out: number[],
    is_text_out: boolean[]
  ) => number;
  lattice_blobs_gc?: (
    db: unknown,
    chunks_compacted_out: Array<number | bigint>,
    bytes_reclaimed_out: Array<number | bigint>
  ) => number;

  // Utility
  lattice_version: () => string;
  lattice_error_message: (code: number) => string;
  lattice_cli_run?: (argc: number, argv: string[] | null) => number;
}

let _bindings: LatticeBindings | null = null;

/**
 * Try to bind a function, returning a throwing stub if not found.
 * This allows graceful handling of functions not yet in the shared library.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
function tryFunc(lib: ReturnType<typeof getLibrary>, name: string, ret: string, args: unknown[]): any {
  try {
    return lib.func(name, ret, args as string[]);
  } catch {
    return () => { throw new Error(`Function '${name}' is not available in the shared library`); };
  }
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
function tryOptionalFunc(lib: ReturnType<typeof getLibrary>, name: string, ret: string, args: unknown[]): any | undefined {
  try {
    return lib.func(name, ret, args as string[]);
  } catch {
    return undefined;
  }
}

/**
 * Create the FFI bindings by loading functions from the library.
 */
function createBindings(): LatticeBindings {
  const lib = getLibrary();

  // Pointer types for out parameters
  const DatabasePtr = koffi.pointer(LatticeDatabase);
  const DatabasePtrPtr = koffi.pointer(DatabasePtr);
  const TxnPtr = koffi.pointer(LatticeTxn);
  const TxnPtrPtr = koffi.pointer(TxnPtr);
  const QueryPtr = koffi.pointer(LatticeQuery);
  const QueryPtrPtr = koffi.pointer(QueryPtr);
  const ResultPtr = koffi.pointer(LatticeResult);
  const ResultPtrPtr = koffi.pointer(ResultPtr);
  const VectorResultPtr = koffi.pointer(LatticeVectorResult);
  const VectorResultPtrPtr = koffi.pointer(VectorResultPtr);
  const FtsResultPtr = koffi.pointer(LatticeFtsResult);
  const FtsResultPtrPtr = koffi.pointer(FtsResultPtr);
  const EdgeResultPtr = koffi.pointer(LatticeEdgeResult);
  const EdgeResultPtrPtr = koffi.pointer(EdgeResultPtr);
  const StreamBatchPtr = koffi.pointer(LatticeStreamBatch);
  const StreamBatchPtrPtr = koffi.pointer(StreamBatchPtr);
  const OpenOptionsPtr = koffi.pointer(LatticeOpenOptions);
  const OpenOptionsV2Ptr = koffi.pointer(LatticeOpenOptionsV2);
  const OpenOptionsV3Ptr = koffi.pointer(LatticeOpenOptionsV3);
  const OpenOptionsV4Ptr = koffi.pointer(LatticeOpenOptionsV4);
  const OpenOptionsV5Ptr = koffi.pointer(LatticeOpenOptionsV5);
  const OpenOptionsV6Ptr = koffi.pointer(LatticeOpenOptionsV6);
  const CheckpointStatsPtr = koffi.pointer(LatticeCheckpointStats);
  const BackupStatsPtr = koffi.pointer(LatticeBackupStats);
  const MergeStatsPtr = koffi.pointer(LatticeMergeStats);
  const ValuePtr = koffi.pointer(LatticeValue);
  const ValueConstPtr = koffi.pointer(LatticeValue);
  const ValueConstPtrPtr = koffi.pointer(ValueConstPtr);
  const EmbeddingClientPtr = koffi.pointer(LatticeEmbeddingClient);
  const EmbeddingClientPtrPtr = koffi.pointer(EmbeddingClientPtr);
  const EmbeddingConfigPtr = koffi.pointer(LatticeEmbeddingConfig);
  const NodeWithVectorPtr = koffi.pointer(LatticeNodeWithVector);
  const PackedResultPtr = koffi.pointer(LatticePackedResult);
  const PackedResultPtrPtr = koffi.pointer(PackedResultPtr);
  const PprResultPtr = koffi.pointer(LatticePprResult);
  const PprResultPtrPtr = koffi.pointer(PprResultPtr);
  const ContextResultPtr = koffi.pointer(LatticeContextResult);
  const ContextResultPtrPtr = koffi.pointer(ContextResultPtr);
  const ContextOptionsPtr = koffi.pointer(LatticeContextOptions);
  const ContextOptionsV2Ptr = koffi.pointer(LatticeContextOptionsV2);
  const ContextOptionsV3Ptr = koffi.pointer(LatticeContextOptionsV3);
  const ContextOptionsV4Ptr = koffi.pointer(LatticeContextOptionsV4);
  const PropertyEntryPtr = koffi.pointer(LatticePropertyEntry);
  const TemporalEdgeOptionsPtr = koffi.pointer(LatticeTemporalEdgeOptions);
  const ForgetClosureOptionsPtr = koffi.pointer(LatticeForgetClosureOptions);
  const ResolveEntityOptionsPtr = koffi.pointer(LatticeResolveEntityOptions);
  const ResolveEntityResultPtr = koffi.pointer(LatticeResolveEntityResult);
  const IndexOptionsPtr = koffi.pointer(LatticeIndexOptions);
  const IndexStatsPtr = koffi.pointer(LatticeIndexStats);
  const HierarchyOptionsPtr = koffi.pointer(LatticeHierarchyOptions);
  const HierarchyStatsPtr = koffi.pointer(LatticeHierarchyStats);
  const SnapshotDeltaInfoPtr = koffi.pointer(LatticeSnapshotDeltaInfo);
  const SpanPtr = koffi.pointer(LatticeSpan);

  return {
    // Database operations
    lattice_open: lib.func('lattice_open', 'int', [
      'str', // path
      OpenOptionsPtr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_open_v2: tryOptionalFunc(lib, 'lattice_open_v2', 'int', [
      'str', // path
      OpenOptionsV2Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_open_v3: tryOptionalFunc(lib, 'lattice_open_v3', 'int', [
      'str', // path
      OpenOptionsV3Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_open_v4: tryOptionalFunc(lib, 'lattice_open_v4', 'int', [
      'str', // path
      OpenOptionsV4Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_open_v5: tryOptionalFunc(lib, 'lattice_open_v5', 'int', [
      'str', // path
      OpenOptionsV5Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_open_v6: tryOptionalFunc(lib, 'lattice_open_v6', 'int', [
      'str', // path
      OpenOptionsV6Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_open_encrypted: tryOptionalFunc(lib, 'lattice_open_encrypted', 'int', [
      'str', // path
      'const uint8_t*', // encryption_key
      'size_t', // key_len
      OpenOptionsV5Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_open_encrypted_v6: tryOptionalFunc(lib, 'lattice_open_encrypted_v6', 'int', [
      'str', // path
      'const uint8_t*', // encryption_key
      'size_t', // key_len
      OpenOptionsV6Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_changefeed_status: tryOptionalFunc(lib, 'lattice_changefeed_status', 'int', [
      DatabasePtr,
      koffi.out(koffi.pointer('uint8')), // retention_out
      koffi.out(koffi.pointer('uint64')), // retention_value_out
      koffi.out(koffi.pointer('uint64')), // oldest_sequence_out
      koffi.out(koffi.pointer('uint64')), // last_sequence_out
    ]),
    lattice_changefeed_trim: tryOptionalFunc(lib, 'lattice_changefeed_trim', 'int', [
      DatabasePtr,
      koffi.out(koffi.pointer('uint64')), // removed_out
    ]),
    lattice_serialize: tryOptionalFunc(lib, 'lattice_serialize', 'int', [
      DatabasePtr,
      koffi.out(koffi.pointer('void*')), // bytes_out - raw pointer for manual free
      koffi.out(koffi.pointer('size_t')), // len_out
    ]),
    lattice_deserialize: tryOptionalFunc(lib, 'lattice_deserialize', 'int', [
      'uint8_t*', // bytes
      'size_t', // len
      OpenOptionsV4Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_deserialize_borrowed: tryOptionalFunc(lib, 'lattice_deserialize_borrowed', 'int', [
      'uint8_t*', // bytes
      'size_t', // len
      OpenOptionsV4Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_deserialize_v5: tryOptionalFunc(lib, 'lattice_deserialize_v5', 'int', [
      'uint8_t*', // bytes
      'size_t', // len
      OpenOptionsV5Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_deserialize_borrowed_v5: tryOptionalFunc(lib, 'lattice_deserialize_borrowed_v5', 'int', [
      'uint8_t*', // bytes
      'size_t', // len
      OpenOptionsV5Ptr, // options
      koffi.out(DatabasePtrPtr), // db_out
    ]),
    lattice_free_bytes: tryOptionalFunc(lib, 'lattice_free_bytes', 'void', [
      'void*',
      'size_t',
    ]),
    lattice_close: lib.func('lattice_close', 'int', [DatabasePtr]),
    lattice_checkpoint: tryOptionalFunc(lib, 'lattice_checkpoint', 'int', [
      DatabasePtr,
      'int', // mode
      CheckpointStatsPtr, // stats_out (may be NULL)
    ]),
    lattice_set_auto_checkpoint: tryOptionalFunc(lib, 'lattice_set_auto_checkpoint', 'int', [
      DatabasePtr,
      'uint64', // max_wal_frames
      'uint64', // min_interval_ms
    ]),
    lattice_database_backup: tryOptionalFunc(lib, 'lattice_database_backup', 'int', [
      DatabasePtr,
      'str',
      BackupStatsPtr,
    ]),
    lattice_database_fork: tryOptionalFunc(lib, 'lattice_database_fork', 'int', [
      DatabasePtr,
      koffi.out(DatabasePtrPtr),
    ]),
    lattice_database_diff_json: tryOptionalFunc(lib, 'lattice_database_diff_json', 'int', [
      DatabasePtr,
      DatabasePtr,
      koffi.out(koffi.pointer('void*')),
      koffi.out(koffi.pointer('size_t')),
    ]),
    lattice_database_merge_fork: tryOptionalFunc(lib, 'lattice_database_merge_fork', 'int', [
      DatabasePtr,
      DatabasePtr,
      MergeStatsPtr,
    ]),
    lattice_database_metrics_json: tryOptionalFunc(lib, 'lattice_database_metrics_json', 'int', [
      DatabasePtr,
      koffi.out(koffi.pointer('void*')),
      koffi.out(koffi.pointer('size_t')),
    ]),
    lattice_database_metrics_prometheus: tryOptionalFunc(
      lib,
      'lattice_database_metrics_prometheus',
      'int',
      [
        DatabasePtr,
        koffi.out(koffi.pointer('void*')),
        koffi.out(koffi.pointer('size_t')),
      ]
    ),
    lattice_database_metrics_reset: tryOptionalFunc(
      lib,
      'lattice_database_metrics_reset',
      'int',
      [DatabasePtr]
    ),
    lattice_database_set_slow_query_threshold_us: tryOptionalFunc(
      lib,
      'lattice_database_set_slow_query_threshold_us',
      'int',
      [DatabasePtr, 'uint64']
    ),
    lattice_database_clear_slow_queries: tryOptionalFunc(
      lib,
      'lattice_database_clear_slow_queries',
      'int',
      [DatabasePtr]
    ),

    // Transaction operations
    lattice_begin: lib.func('lattice_begin', 'int', [
      DatabasePtr,
      'int', // mode
      koffi.out(TxnPtrPtr), // txn_out
    ]),
    lattice_commit: lib.func('lattice_commit', 'int', [TxnPtr]),
    lattice_rollback: lib.func('lattice_rollback', 'int', [TxnPtr]),

    // Node operations
    lattice_node_create: lib.func('lattice_node_create', 'int', [
      TxnPtr,
      'str', // label
      koffi.out(koffi.pointer('uint64')), // node_out
    ]),
    lattice_node_add_label: lib.func('lattice_node_add_label', 'int', [
      TxnPtr,
      'uint64', // node_id
      'str', // label
    ]),
    lattice_node_remove_label: lib.func('lattice_node_remove_label', 'int', [
      TxnPtr,
      'uint64', // node_id
      'str', // label
    ]),
    lattice_node_delete: lib.func('lattice_node_delete', 'int', [
      TxnPtr,
      'uint64', // node_id
    ]),
    lattice_node_detach_delete: tryOptionalFunc(lib, 'lattice_node_detach_delete', 'int', [
      TxnPtr,
      'uint64', // node_id
    ]),
    lattice_node_exists: lib.func('lattice_node_exists', 'int', [
      TxnPtr,
      'uint64', // node_id
      koffi.out(koffi.pointer('bool')), // exists_out
    ]),
    lattice_node_get_labels: lib.func('lattice_node_get_labels', 'int', [
      TxnPtr,
      'uint64', // node_id
      koffi.out(koffi.pointer('void*')), // labels_out - raw pointer for manual free
    ]),
    lattice_get_nodes_by_label: lib.func('lattice_get_nodes_by_label', 'int', [
      DatabasePtr,
      'str', // label
      'size_t', // label_len
      koffi.out(koffi.pointer('void*')), // node_ids_out - raw pointer for manual free
      koffi.out(koffi.pointer('size_t')), // count_out
    ]),
    lattice_get_nodes_by_label_txn: lib.func('lattice_get_nodes_by_label_txn', 'int', [
      TxnPtr,
      'str', // label
      'size_t', // label_len
      koffi.out(koffi.pointer('void*')), // node_ids_out - raw pointer for manual free
      koffi.out(koffi.pointer('size_t')), // count_out
    ]),
    lattice_node_property_index_create: lib.func('lattice_node_property_index_create', 'int', [
      DatabasePtr,
      'str',
      'str',
    ]),
    lattice_node_property_index_drop: lib.func('lattice_node_property_index_drop', 'int', [
      DatabasePtr,
      'str',
      'str',
    ]),
    lattice_nodes_find_by_label_property: lib.func('lattice_nodes_find_by_label_property', 'int', [
      TxnPtr,
      'str',
      'str',
      ValuePtr,
      'size_t',
      koffi.out(koffi.pointer('void*')),
      koffi.out(koffi.pointer('size_t')),
    ]),
    lattice_edge_property_index_create: lib.func('lattice_edge_property_index_create', 'int', [
      DatabasePtr,
      'str',
      'str',
    ]),
    lattice_edge_property_index_drop: lib.func('lattice_edge_property_index_drop', 'int', [
      DatabasePtr,
      'str',
      'str',
    ]),
    lattice_edges_find_by_type_property: lib.func('lattice_edges_find_by_type_property', 'int', [
      TxnPtr,
      'str',
      'str',
      ValuePtr,
      'size_t',
      koffi.out(koffi.pointer('void*')),
      koffi.out(koffi.pointer('size_t')),
    ]),
    lattice_free_node_ids: lib.func('lattice_free_node_ids', 'void', [
      'void*',
      'size_t',
    ]),
    lattice_free_edge_ids: lib.func('lattice_free_edge_ids', 'void', [
      'void*',
      'size_t',
    ]),
    lattice_free_string: lib.func('lattice_free_string', 'void', ['void*']),
    lattice_value_free: lib.func('lattice_value_free', 'void', [ValuePtr]),
    lattice_node_set_property: lib.func('lattice_node_set_property', 'int', [
      TxnPtr,
      'uint64', // node_id
      'str', // key
      ValuePtr, // value
    ]),
    lattice_node_get_property: lib.func('lattice_node_get_property', 'int', [
      TxnPtr,
      'uint64', // node_id
      'str', // key
      ValuePtr, // value_out
    ]),
    lattice_node_get_properties: tryOptionalFunc(lib, 'lattice_node_get_properties', 'int', [
      TxnPtr,
      'uint64', // node_id
      ValuePtr, // value_out
    ]),
    lattice_stream_publish: lib.func('lattice_stream_publish', 'int', [
      TxnPtr,
      koffi.pointer('uint8_t'),
      'size_t',
      koffi.pointer('uint8_t'),
      'size_t',
      ValuePtr,
    ]),
    lattice_stream_publish_get_sequence: lib.func('lattice_stream_publish_get_sequence', 'int', [
      TxnPtr,
      koffi.pointer('uint8_t'),
      'size_t',
      koffi.pointer('uint8_t'),
      'size_t',
      ValuePtr,
      koffi.out(koffi.pointer('uint64')),
    ]),
    lattice_stream_read: lib.func('lattice_stream_read', 'int', [
      DatabasePtr,
      koffi.pointer('uint8_t'),
      'size_t',
      'uint64',
      'size_t',
      'uint32',
      koffi.out(StreamBatchPtrPtr),
    ]),
    lattice_stream_batch_count: lib.func('lattice_stream_batch_count', 'size_t', [
      StreamBatchPtr,
    ]),
    lattice_stream_batch_get: lib.func('lattice_stream_batch_get', 'int', [
      StreamBatchPtr,
      'size_t',
      koffi.out(koffi.pointer('uint64')),
      koffi.out(koffi.pointer('void*')),
      koffi.out(koffi.pointer('size_t')),
      koffi.out(ValueConstPtrPtr),
    ]),
    lattice_stream_batch_free: lib.func('lattice_stream_batch_free', 'void', [
      StreamBatchPtr,
    ]),
    lattice_stream_get_offset: lib.func('lattice_stream_get_offset', 'int', [
      DatabasePtr,
      koffi.pointer('uint8_t'),
      'size_t',
      koffi.pointer('uint8_t'),
      'size_t',
      koffi.out(koffi.pointer('bool')),
      koffi.out(koffi.pointer('uint64')),
    ]),
    lattice_stream_set_offset: lib.func('lattice_stream_set_offset', 'int', [
      TxnPtr,
      koffi.pointer('uint8_t'),
      'size_t',
      koffi.pointer('uint8_t'),
      'size_t',
      'uint64',
    ]),
    lattice_stream_trim: lib.func('lattice_stream_trim', 'int', [
      TxnPtr,
      koffi.pointer('uint8_t'),
      'size_t',
      'uint64',
    ]),
    lattice_node_set_vector: lib.func('lattice_node_set_vector', 'int', [
      TxnPtr,
      'uint64', // node_id
      'str', // key
      koffi.pointer('float'), // vector
      'uint32', // dimensions
    ]),
    lattice_node_get_vector: tryOptionalFunc(lib, 'lattice_node_get_vector', 'int', [
      TxnPtr,
      'uint64', // node_id
      'str', // key
      koffi.out(koffi.pointer(koffi.pointer('float'))), // vector_out
      koffi.out(koffi.pointer('uint32')), // dimensions_out
    ]),
    lattice_free_vector: tryOptionalFunc(lib, 'lattice_free_vector', 'void', [
      koffi.pointer('float'), // vector
      'uint32', // dimensions
    ]),
    lattice_node_remove_vector: tryOptionalFunc(lib, 'lattice_node_remove_vector', 'int', [
      TxnPtr,
      'uint64', // node_id
      'str', // key
    ]),
    lattice_node_has_vector: tryOptionalFunc(lib, 'lattice_node_has_vector', 'int', [
      TxnPtr,
      'uint64',
      'str',
      koffi.out(koffi.pointer('bool')),
    ]),
    lattice_node_upsert_by_key: tryOptionalFunc(lib, 'lattice_node_upsert_by_key', 'int', [
      TxnPtr,
      'str',
      'str',
      ValuePtr,
      PropertyEntryPtr,
      'uint32',
      koffi.out(koffi.pointer('uint64')),
      koffi.out(koffi.pointer('bool')),
    ]),
    lattice_edge_assert_temporal: tryOptionalFunc(lib, 'lattice_edge_assert_temporal', 'int', [
      TxnPtr,
      TemporalEdgeOptionsPtr,
      koffi.out(koffi.pointer('uint64')),
      koffi.out(koffi.pointer('uint32')),
    ]),
    lattice_forget_closure: tryOptionalFunc(lib, 'lattice_forget_closure', 'int', [
      TxnPtr,
      'const uint64_t*',
      'size_t',
      ForgetClosureOptionsPtr,
      koffi.out(koffi.pointer('uint32')),
      koffi.out(koffi.pointer('uint32')),
    ]),
    lattice_batch_insert: lib.func('lattice_batch_insert', 'int', [
      TxnPtr,
      NodeWithVectorPtr, // nodes array
      'uint32', // count
      koffi.out(koffi.pointer('uint64')), // node_ids_out
      koffi.out(koffi.pointer('uint32')), // count_out
    ]),
    lattice_batch_insert_nodes: tryOptionalFunc(lib, 'lattice_batch_insert_nodes', 'int', [
      TxnPtr,
      'const lattice_node_spec*', // nodes array
      'uint32', // count
      koffi.out(koffi.pointer('uint64')), // node_ids_out
      koffi.out(koffi.pointer('uint32')), // count_out
    ]),
    lattice_batch_insert_edges: tryOptionalFunc(lib, 'lattice_batch_insert_edges', 'int', [
      TxnPtr,
      'const lattice_edge_spec*', // edges array
      'uint32', // count
      koffi.out(koffi.pointer('uint64')), // edge_ids_out
      koffi.out(koffi.pointer('uint32')), // count_out
    ]),

    // Vector search operations
    lattice_vector_search: lib.func('lattice_vector_search', 'int', [
      DatabasePtr,
      koffi.pointer('float'), // vector
      'uint32', // dimensions
      'uint32', // k
      'uint16', // ef_search
      koffi.out(VectorResultPtrPtr), // result_out
    ]),
    lattice_vector_search_txn: lib.func('lattice_vector_search_txn', 'int', [
      TxnPtr,
      koffi.pointer('float'), // vector
      'uint32', // dimensions
      'uint32', // k
      'uint16', // ef_search
      koffi.out(VectorResultPtrPtr), // result_out
    ]),
    lattice_node_vector_index_create: tryOptionalFunc(lib, 'lattice_node_vector_index_create', 'int', [
      DatabasePtr,
      'str',
      'str',
      'uint16',
      'uint8',
      'uint16',
      'uint16',
    ]),
    lattice_node_vector_index_create_with_options: tryOptionalFunc(lib, 'lattice_node_vector_index_create_with_options', 'int', [
      DatabasePtr,
      'str',
      'str',
      koffi.pointer(LatticeNodeVectorIndexOptions),
    ]),
    lattice_node_vector_index_drop: tryOptionalFunc(lib, 'lattice_node_vector_index_drop', 'int', [
      DatabasePtr,
      'str',
      'str',
    ]),
    lattice_node_vector_index_exists: tryOptionalFunc(lib, 'lattice_node_vector_index_exists', 'int', [
      DatabasePtr,
      'str',
      'str',
      koffi.out(koffi.pointer('bool')),
    ]),
    lattice_vector_search_index: tryOptionalFunc(lib, 'lattice_vector_search_index', 'int', [
      DatabasePtr,
      'str',
      'str',
      koffi.pointer('float'),
      'uint32',
      'uint32',
      'uint16',
      koffi.out(VectorResultPtrPtr),
    ]),
    lattice_vector_search_index_txn: tryOptionalFunc(lib, 'lattice_vector_search_index_txn', 'int', [
      TxnPtr,
      'str',
      'str',
      koffi.pointer('float'),
      'uint32',
      'uint32',
      'uint16',
      koffi.out(VectorResultPtrPtr),
    ]),
    lattice_vector_search_filtered: tryOptionalFunc(
      lib,
      'lattice_vector_search_filtered',
      'int',
      [
        DatabasePtr,
        'str',
        'str',
        koffi.pointer('float'),
        'uint32',
        'uint32',
        'uint16',
        'str',
        ValuePtr,
        koffi.out(VectorResultPtrPtr),
      ]
    ),
    lattice_vector_search_filtered_txn: tryOptionalFunc(
      lib,
      'lattice_vector_search_filtered_txn',
      'int',
      [
        TxnPtr,
        'str',
        'str',
        koffi.pointer('float'),
        'uint32',
        'uint32',
        'uint16',
        'str',
        ValuePtr,
        koffi.out(VectorResultPtrPtr),
      ]
    ),
    lattice_vector_result_count: lib.func('lattice_vector_result_count', 'uint32', [
      VectorResultPtr,
    ]),
    lattice_vector_result_get: lib.func('lattice_vector_result_get', 'int', [
      VectorResultPtr,
      'uint32', // index
      koffi.out(koffi.pointer('uint64')), // node_id_out
      koffi.out(koffi.pointer('float')), // distance_out
    ]),
    lattice_vector_result_free: lib.func('lattice_vector_result_free', 'void', [
      VectorResultPtr,
    ]),

    // Full-text search operations
    lattice_fts_search: lib.func('lattice_fts_search', 'int', [
      DatabasePtr,
      'str', // label
      'str', // property
      'str', // query
      'uintptr_t', // query_len (size_t)
      'uint32', // limit
      koffi.out(FtsResultPtrPtr), // result_out
    ]),
    lattice_fts_search_txn: lib.func('lattice_fts_search_txn', 'int', [
      TxnPtr,
      'str', // label
      'str', // property
      'str', // query
      'uintptr_t', // query_len (size_t)
      'uint32', // limit
      koffi.out(FtsResultPtrPtr), // result_out
    ]),
    lattice_fts_search_fuzzy: tryFunc(lib, 'lattice_fts_search_fuzzy', 'int', [
      DatabasePtr,
      'str', // label
      'str', // property
      'str', // query
      'uintptr_t', // query_len (size_t)
      'uint32', // limit
      'uint32', // max_distance
      'uint32', // min_term_length
      koffi.out(FtsResultPtrPtr), // result_out
    ]),
    lattice_fts_search_fuzzy_txn: tryFunc(lib, 'lattice_fts_search_fuzzy_txn', 'int', [
      TxnPtr,
      'str', // label
      'str', // property
      'str', // query
      'uintptr_t', // query_len (size_t)
      'uint32', // limit
      'uint32', // max_distance
      'uint32', // min_term_length
      koffi.out(FtsResultPtrPtr), // result_out
    ]),
    lattice_fts_search_filtered: tryOptionalFunc(lib, 'lattice_fts_search_filtered', 'int', [
      DatabasePtr,
      'str',
      'str',
      'str',
      'uint32',
      'str',
      ValuePtr,
      koffi.out(FtsResultPtrPtr),
    ]),
    lattice_fts_search_filtered_txn: tryOptionalFunc(
      lib,
      'lattice_fts_search_filtered_txn',
      'int',
      [
        TxnPtr,
        'str',
        'str',
        'str',
        'uint32',
        'str',
        ValuePtr,
        koffi.out(FtsResultPtrPtr),
      ]
    ),
    lattice_node_fts_index_create: lib.func('lattice_node_fts_index_create', 'int', [
      DatabasePtr,
      'str',
      'str',
    ]),
    lattice_node_fts_index_create_with_options: tryOptionalFunc(
      lib,
      'lattice_node_fts_index_create_with_options',
      'int',
      [DatabasePtr, 'str', 'str', koffi.pointer(LatticeFtsIndexOptions)]
    ),
    lattice_node_fts_index_drop: lib.func('lattice_node_fts_index_drop', 'int', [
      DatabasePtr,
      'str',
      'str',
    ]),
    lattice_node_fts_index_exists: lib.func('lattice_node_fts_index_exists', 'int', [
      DatabasePtr,
      'str',
      'str',
      koffi.out(koffi.pointer('bool')),
    ]),
    lattice_edge_fts_index_create: lib.func('lattice_edge_fts_index_create', 'int', [
      DatabasePtr,
      'str',
      'str',
    ]),
    lattice_edge_fts_index_create_with_options: tryOptionalFunc(
      lib,
      'lattice_edge_fts_index_create_with_options',
      'int',
      [DatabasePtr, 'str', 'str', koffi.pointer(LatticeFtsIndexOptions)]
    ),
    lattice_edge_fts_index_drop: lib.func('lattice_edge_fts_index_drop', 'int', [
      DatabasePtr,
      'str',
      'str',
    ]),
    lattice_edge_fts_index_exists: lib.func('lattice_edge_fts_index_exists', 'int', [
      DatabasePtr,
      'str',
      'str',
      koffi.out(koffi.pointer('bool')),
    ]),
    lattice_fts_result_count: lib.func('lattice_fts_result_count', 'uint32', [
      FtsResultPtr,
    ]),
    lattice_fts_result_get: lib.func('lattice_fts_result_get', 'int', [
      FtsResultPtr,
      'uint32', // index
      koffi.out(koffi.pointer('uint64')), // node_id_out
      koffi.out(koffi.pointer('float')), // score_out
    ]),
    lattice_fts_result_free: lib.func('lattice_fts_result_free', 'void', [
      FtsResultPtr,
    ]),

    // Edge operations
    lattice_edge_create: lib.func('lattice_edge_create', 'int', [
      TxnPtr,
      'uint64', // source
      'uint64', // target
      'str', // edge_type
      koffi.out(koffi.pointer('uint64')), // edge_out
    ]),
    lattice_edge_delete: lib.func('lattice_edge_delete', 'int', [
      TxnPtr,
      'uint64', // source
      'uint64', // target
      'str', // edge_type
    ]),
    lattice_edge_set_property: lib.func('lattice_edge_set_property', 'int', [
      TxnPtr,
      'uint64', // edge_id
      'str', // key
      ValuePtr, // value
    ]),
    lattice_edge_get_property: lib.func('lattice_edge_get_property', 'int', [
      TxnPtr,
      'uint64', // edge_id
      'str', // key
      ValuePtr, // value_out
    ]),
    lattice_edge_get_properties: tryOptionalFunc(lib, 'lattice_edge_get_properties', 'int', [
      TxnPtr,
      'uint64', // edge_id
      ValuePtr, // value_out
    ]),
    lattice_edge_remove_property: lib.func('lattice_edge_remove_property', 'int', [
      TxnPtr,
      'uint64', // edge_id
      'str', // key
    ]),
    lattice_edge_get_outgoing: lib.func('lattice_edge_get_outgoing', 'int', [
      TxnPtr,
      'uint64', // node_id
      koffi.out(EdgeResultPtrPtr), // result_out
    ]),
    lattice_edge_get_incoming: lib.func('lattice_edge_get_incoming', 'int', [
      TxnPtr,
      'uint64', // node_id
      koffi.out(EdgeResultPtrPtr), // result_out
    ]),
    lattice_edge_get_outgoing_by_type: lib.func('lattice_edge_get_outgoing_by_type', 'int', [
      TxnPtr,
      'uint64', // node_id
      'str', // edge_type
      'size_t', // limit
      koffi.out(EdgeResultPtrPtr), // result_out
    ]),
    lattice_edge_get_incoming_by_type: lib.func('lattice_edge_get_incoming_by_type', 'int', [
      TxnPtr,
      'uint64', // node_id
      'str', // edge_type
      'size_t', // limit
      koffi.out(EdgeResultPtrPtr), // result_out
    ]),
    lattice_edge_result_count: lib.func('lattice_edge_result_count', 'uint32', [
      EdgeResultPtr,
    ]),
    lattice_edge_result_get_id: lib.func('lattice_edge_result_get_id', 'int', [
      EdgeResultPtr,
      'uint32', // index
      koffi.out(koffi.pointer('uint64')), // edge_id_out
    ]),
    lattice_edge_result_get: lib.func('lattice_edge_result_get', 'int', [
      EdgeResultPtr,
      'uint32', // index
      koffi.out(koffi.pointer('uint64')), // source_out
      koffi.out(koffi.pointer('uint64')), // target_out
      koffi.out(koffi.pointer('void*')), // edge_type_out: read edge_type_len_out bytes
      koffi.out(koffi.pointer('uint32')), // edge_type_len_out
    ]),
    lattice_edge_result_free: lib.func('lattice_edge_result_free', 'void', [
      EdgeResultPtr,
    ]),

    // Query operations
    lattice_query_prepare: lib.func('lattice_query_prepare', 'int', [
      DatabasePtr,
      'str', // cypher
      koffi.out(QueryPtrPtr), // query_out
    ]),
    lattice_query_bind: lib.func('lattice_query_bind', 'int', [
      QueryPtr,
      'str', // name
      ValuePtr, // value
    ]),
    lattice_query_bind_vector: lib.func('lattice_query_bind_vector', 'int', [
      QueryPtr,
      'str', // name
      koffi.pointer('float'), // vector
      'uint32', // dimensions
    ]),
    lattice_query_execute: lib.func('lattice_query_execute', 'int', [
      QueryPtr,
      TxnPtr,
      koffi.out(ResultPtrPtr), // result_out
    ]),
    lattice_query_last_error_stage: lib.func('lattice_query_last_error_stage', 'int', [
      QueryPtr,
    ]),
    lattice_query_last_error_message: lib.func('lattice_query_last_error_message', 'str', [
      QueryPtr,
    ]),
    lattice_query_last_error_code: lib.func('lattice_query_last_error_code', 'str', [
      QueryPtr,
    ]),
    lattice_query_writes: lib.func('lattice_query_writes', 'bool', [
      QueryPtr,
    ]),
    lattice_query_last_error_has_location: lib.func('lattice_query_last_error_has_location', 'bool', [
      QueryPtr,
    ]),
    lattice_query_last_error_line: lib.func('lattice_query_last_error_line', 'uint32', [
      QueryPtr,
    ]),
    lattice_query_last_error_column: lib.func('lattice_query_last_error_column', 'uint32', [
      QueryPtr,
    ]),
    lattice_query_last_error_length: lib.func('lattice_query_last_error_length', 'uint32', [
      QueryPtr,
    ]),
    lattice_query_free: lib.func('lattice_query_free', 'void', [QueryPtr]),
    lattice_query_cache_clear: lib.func('lattice_query_cache_clear', 'int', [DatabasePtr]),
    lattice_query_cache_stats: lib.func('lattice_query_cache_stats', 'int', [
      DatabasePtr,
      koffi.out(koffi.pointer('uint32')),
      koffi.out(koffi.pointer('uint64')),
      koffi.out(koffi.pointer('uint64')),
    ]),

    // Result operations
    lattice_result_next: lib.func('lattice_result_next', 'bool', [ResultPtr]),
    lattice_result_column_count: lib.func('lattice_result_column_count', 'uint32', [
      ResultPtr,
    ]),
    lattice_result_column_name: lib.func('lattice_result_column_name', 'str', [
      ResultPtr,
      'uint32', // index
    ]),
    lattice_result_get: lib.func('lattice_result_get', 'int', [
      ResultPtr,
      'uint32', // index
      ValuePtr, // value_out
    ]),
    lattice_result_free: lib.func('lattice_result_free', 'void', [ResultPtr]),

    // Packed batch query operations
    lattice_query_execute_packed: tryOptionalFunc(lib, 'lattice_query_execute_packed', 'int', [
      QueryPtr,
      TxnPtr,
      koffi.out(PackedResultPtrPtr),
    ]),
    lattice_database_query_packed: tryOptionalFunc(lib, 'lattice_database_query_packed', 'int', [
      DatabasePtr,
      'const uint8_t*', // cypher UTF-8 buffer
      'size_t', // cypher_len
      'const lattice_query_param*', // _In_ const params array
      'size_t', // param_count
      koffi.out(PackedResultPtrPtr),
    ]),
    lattice_packed_result_data: tryOptionalFunc(lib, 'lattice_packed_result_data', 'int', [
      PackedResultPtr,
      koffi.out(koffi.pointer('void*')),
      koffi.out(koffi.pointer('size_t')),
    ]),
    lattice_packed_result_error_stage: tryOptionalFunc(
      lib,
      'lattice_packed_result_error_stage',
      'int',
      [PackedResultPtr]
    ),
    lattice_packed_result_error_message: tryOptionalFunc(
      lib,
      'lattice_packed_result_error_message',
      'str',
      [PackedResultPtr]
    ),
    lattice_packed_result_error_code: tryOptionalFunc(
      lib,
      'lattice_packed_result_error_code',
      'str',
      [PackedResultPtr]
    ),
    lattice_packed_result_error_has_location: tryOptionalFunc(
      lib,
      'lattice_packed_result_error_has_location',
      'bool',
      [
        PackedResultPtr,
        koffi.out(koffi.pointer('uint32')),
        koffi.out(koffi.pointer('uint32')),
        koffi.out(koffi.pointer('uint32')),
      ]
    ),
    lattice_packed_result_free: tryOptionalFunc(lib, 'lattice_packed_result_free', 'void', [
      PackedResultPtr,
    ]),

    // GraphRAG context retrieval & Personalized PageRank
    lattice_graph_ppr: tryOptionalFunc(lib, 'lattice_graph_ppr', 'int', [
      DatabasePtr,
      'const uint64_t*',
      'const double*',
      'size_t',
      'double',
      'double',
      'uint16',
      'uint32',
      'bool',
      koffi.out(PprResultPtrPtr),
    ]),
    lattice_graph_ppr_txn: tryOptionalFunc(lib, 'lattice_graph_ppr_txn', 'int', [
      TxnPtr,
      'const uint64_t*',
      'const double*',
      'size_t',
      'double',
      'double',
      'uint16',
      'uint32',
      'bool',
      koffi.out(PprResultPtrPtr),
    ]),
    lattice_ppr_result_count: tryOptionalFunc(lib, 'lattice_ppr_result_count', 'uint32', [
      PprResultPtr,
    ]),
    lattice_ppr_result_get: tryOptionalFunc(lib, 'lattice_ppr_result_get', 'int', [
      PprResultPtr,
      'uint32',
      koffi.out(koffi.pointer('uint64')),
      koffi.out(koffi.pointer('double')),
      koffi.out(koffi.pointer('uint16')),
      koffi.out(koffi.pointer('bool')),
    ]),
    lattice_ppr_result_free: tryOptionalFunc(lib, 'lattice_ppr_result_free', 'void', [
      PprResultPtr,
    ]),
    lattice_retrieve_context: tryOptionalFunc(lib, 'lattice_retrieve_context', 'int', [
      DatabasePtr,
      ContextOptionsPtr,
      koffi.out(ContextResultPtrPtr),
    ]),
    lattice_retrieve_context_txn: tryOptionalFunc(lib, 'lattice_retrieve_context_txn', 'int', [
      TxnPtr,
      ContextOptionsPtr,
      koffi.out(ContextResultPtrPtr),
    ]),
    lattice_retrieve_context_v2: tryOptionalFunc(lib, 'lattice_retrieve_context_v2', 'int', [
      DatabasePtr,
      ContextOptionsV2Ptr,
      koffi.out(ContextResultPtrPtr),
    ]),
    lattice_retrieve_context_txn_v2: tryOptionalFunc(
      lib,
      'lattice_retrieve_context_txn_v2',
      'int',
      [TxnPtr, ContextOptionsV2Ptr, koffi.out(ContextResultPtrPtr)]
    ),
    lattice_retrieve_context_v3: tryOptionalFunc(lib, 'lattice_retrieve_context_v3', 'int', [
      DatabasePtr,
      ContextOptionsV3Ptr,
      koffi.out(ContextResultPtrPtr),
    ]),
    lattice_retrieve_context_txn_v3: tryOptionalFunc(
      lib,
      'lattice_retrieve_context_txn_v3',
      'int',
      [TxnPtr, ContextOptionsV3Ptr, koffi.out(ContextResultPtrPtr)]
    ),
    lattice_retrieve_context_v4: tryOptionalFunc(lib, 'lattice_retrieve_context_v4', 'int', [
      DatabasePtr,
      ContextOptionsV4Ptr,
      koffi.out(ContextResultPtrPtr),
    ]),
    lattice_retrieve_context_txn_v4: tryOptionalFunc(
      lib,
      'lattice_retrieve_context_txn_v4',
      'int',
      [TxnPtr, ContextOptionsV4Ptr, koffi.out(ContextResultPtrPtr)]
    ),
    lattice_resolve_entity: tryOptionalFunc(lib, 'lattice_resolve_entity', 'int', [
      TxnPtr,
      ResolveEntityOptionsPtr,
      koffi.out(ResolveEntityResultPtr),
    ]),
    lattice_index_directory: tryOptionalFunc(lib, 'lattice_index_directory', 'int', [
      DatabasePtr,
      'str',
      IndexOptionsPtr,
      koffi.out(IndexStatsPtr),
    ]),
    lattice_refresh_hierarchy: tryOptionalFunc(lib, 'lattice_refresh_hierarchy', 'int', [
      DatabasePtr,
      HierarchyOptionsPtr,
      koffi.out(HierarchyStatsPtr),
    ]),
    lattice_set_community_summary: tryOptionalFunc(
      lib,
      'lattice_set_community_summary',
      'int',
      [DatabasePtr, 'uint64', 'const uint8_t*', 'size_t']
    ),
    lattice_set_community_summary_txn: tryOptionalFunc(
      lib,
      'lattice_set_community_summary_txn',
      'int',
      [TxnPtr, 'uint64', 'const uint8_t*', 'size_t']
    ),
    lattice_database_snapshot_manifest: tryOptionalFunc(
      lib,
      'lattice_database_snapshot_manifest',
      'int',
      [
        DatabasePtr,
        koffi.out(koffi.pointer('void*')),
        koffi.out(koffi.pointer('size_t')),
      ]
    ),
    lattice_database_snapshot_diff: tryOptionalFunc(
      lib,
      'lattice_database_snapshot_diff',
      'int',
      [
        DatabasePtr,
        'const uint8_t*',
        'size_t',
        koffi.out(koffi.pointer('void*')),
        koffi.out(koffi.pointer('size_t')),
      ]
    ),
    lattice_snapshot_manifest_bytes: tryOptionalFunc(
      lib,
      'lattice_snapshot_manifest_bytes',
      'int',
      [
        'const uint8_t*',
        'size_t',
        koffi.out(koffi.pointer('void*')),
        koffi.out(koffi.pointer('size_t')),
      ]
    ),
    lattice_snapshot_diff_bytes: tryOptionalFunc(
      lib,
      'lattice_snapshot_diff_bytes',
      'int',
      [
        'const uint8_t*',
        'size_t',
        'const uint8_t*',
        'size_t',
        koffi.out(koffi.pointer('void*')),
        koffi.out(koffi.pointer('size_t')),
      ]
    ),
    lattice_snapshot_apply_bytes: tryOptionalFunc(
      lib,
      'lattice_snapshot_apply_bytes',
      'int',
      [
        'const uint8_t*',
        'size_t',
        'const uint8_t*',
        'size_t',
        koffi.out(koffi.pointer('void*')),
        koffi.out(koffi.pointer('size_t')),
      ]
    ),
    lattice_snapshot_inspect_delta: tryOptionalFunc(
      lib,
      'lattice_snapshot_inspect_delta',
      'int',
      ['const uint8_t*', 'size_t', koffi.out(SnapshotDeltaInfoPtr)]
    ),
    lattice_context_result_node_count: tryOptionalFunc(
      lib,
      'lattice_context_result_node_count',
      'uint32',
      [ContextResultPtr]
    ),
    lattice_context_result_get_node: tryOptionalFunc(
      lib,
      'lattice_context_result_get_node',
      'int',
      [
        ContextResultPtr,
        'uint32',
        koffi.out(koffi.pointer('uint64')),
        koffi.out(koffi.pointer('double')),
        koffi.out(koffi.pointer('uint16')),
        koffi.out(koffi.pointer('bool')),
      ]
    ),
    lattice_context_result_edge_count: tryOptionalFunc(
      lib,
      'lattice_context_result_edge_count',
      'uint32',
      [ContextResultPtr]
    ),
    lattice_context_result_get_edge: tryOptionalFunc(
      lib,
      'lattice_context_result_get_edge',
      'int',
      [
        ContextResultPtr,
        'uint32',
        koffi.out(koffi.pointer('uint64')),
        koffi.out(koffi.pointer('uint64')),
        koffi.out(koffi.pointer('uint64')),
        koffi.out(koffi.pointer('void*')),
        koffi.out(koffi.pointer('uint32')),
      ]
    ),
    lattice_context_result_json: tryOptionalFunc(lib, 'lattice_context_result_json', 'int', [
      ContextResultPtr,
      koffi.out(koffi.pointer('void*')),
      koffi.out(koffi.pointer('size_t')),
    ]),
    lattice_context_result_free: tryOptionalFunc(lib, 'lattice_context_result_free', 'void', [
      ContextResultPtr,
    ]),

    // Embedding operations (optional - may not be in all builds)
    lattice_hash_embed: tryFunc(lib, 'lattice_hash_embed', 'int', [
      'str', // text
      'uintptr_t', // text_len (size_t)
      'uint16', // dimensions
      koffi.out(koffi.pointer(koffi.pointer('float'))), // vector_out
      koffi.out(koffi.pointer('uint32')), // dims_out
    ]),
    lattice_hash_embed_free: tryFunc(lib, 'lattice_hash_embed_free', 'void', [
      koffi.pointer('float'), // vector
      'uint32', // dimensions
    ]),
    lattice_local_embed: tryOptionalFunc(lib, 'lattice_local_embed', 'int', [
      'str',
      'uintptr_t',
      'str',
      koffi.out(koffi.pointer(koffi.pointer('float'))),
      koffi.out(koffi.pointer('uint32')),
    ]),
    lattice_local_embed_batch: tryOptionalFunc(lib, 'lattice_local_embed_batch', 'int', [
      koffi.pointer('const char*'),
      'const size_t*',
      'size_t',
      'str',
      koffi.out(koffi.pointer(koffi.pointer('float'))),
      koffi.out(koffi.pointer('uint32')),
    ]),
    lattice_local_embed_info: tryOptionalFunc(lib, 'lattice_local_embed_info', 'int', [
      'str',
      'bool',
      koffi.out(koffi.pointer('uint32')),
      koffi.out(koffi.pointer('void*')),
      koffi.out(koffi.pointer('void*')),
    ]),
    lattice_local_rerank: tryOptionalFunc(lib, 'lattice_local_rerank', 'int', [
      'const uint8_t*',
      'uintptr_t',
      koffi.pointer('const char*'),
      'const size_t*',
      'size_t',
      'str',
      koffi.out(koffi.pointer('float')),
    ]),
    lattice_embedding_client_create: tryFunc(lib, 'lattice_embedding_client_create', 'int', [
      EmbeddingConfigPtr, // config
      koffi.out(EmbeddingClientPtrPtr), // client_out
    ]),
    lattice_embedding_client_embed: tryFunc(lib, 'lattice_embedding_client_embed', 'int', [
      EmbeddingClientPtr, // client
      'str', // text
      'uintptr_t', // text_len (size_t)
      koffi.out(koffi.pointer(koffi.pointer('float'))), // vector_out
      koffi.out(koffi.pointer('uint32')), // dims_out
    ]),
    lattice_embedding_client_free: tryFunc(lib, 'lattice_embedding_client_free', 'void', [
      EmbeddingClientPtr, // client
    ]),

    // Content-addressed blobs & zero-copy spans
    lattice_blob_put: tryOptionalFunc(lib, 'lattice_blob_put', 'int', [
      TxnPtr,
      'const uint8_t*',
      'size_t',
      'bool',
      koffi.out(SpanPtr),
    ]),
    lattice_span_read: tryOptionalFunc(lib, 'lattice_span_read', 'int', [
      DatabasePtr,
      TxnPtr,
      LatticeSpan,
      'uint32',
      'uint32',
      koffi.out(koffi.pointer('uint8_t')),
      koffi.out(koffi.pointer('size_t')),
      koffi.out(koffi.pointer('bool')),
    ]),
    lattice_blobs_gc: tryOptionalFunc(lib, 'lattice_blobs_gc', 'int', [
      DatabasePtr,
      koffi.out(koffi.pointer('uint64')),
      koffi.out(koffi.pointer('uint64')),
    ]),

    // Utility
    lattice_version: lib.func('lattice_version', 'str', []),
    lattice_error_message: lib.func('lattice_error_message', 'str', ['int']),
    lattice_cli_run: tryOptionalFunc(lib, 'lattice_cli_run', 'int', [
      'int',
      koffi.pointer('const char*'),
    ]),
  };
}

/**
 * Get the FFI bindings (lazily initialized).
 */
export function getBindings(): LatticeBindings {
  if (!_bindings) {
    _bindings = createBindings();
  }
  return _bindings;
}
