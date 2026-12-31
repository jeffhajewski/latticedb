/**
 * Type definitions for Lattice TypeScript bindings.
 */

/**
 * 16-byte zero-copy slice handle into a content-addressed immutable blob (`BLOBS` B+Tree).
 */
export class Span {
  constructor(
    public readonly blobId: bigint,
    public readonly offset: number,
    public readonly length: number
  ) {}

  slice(subOffset: number, subLength: number): Span {
    if (subOffset < 0 || subLength < 0 || subOffset + subLength > this.length) {
      throw new RangeError('slice exceeds Span bounds');
    }
    return new Span(this.blobId, this.offset + subOffset, subLength);
  }

  equals(other: unknown): boolean {
    return (
      other instanceof Span &&
      this.blobId === other.blobId &&
      this.offset === other.offset &&
      this.length === other.length
    );
  }
}

/**
 * Options for {@link Transaction.putBlob}.
 */
export interface PutBlobOptions {
  /** Whether the payload is UTF-8 text (defaults to `true` for strings, `false` for `Uint8Array`). */
  isText?: boolean;
}

/**
 * Options for ranged streaming reads via {@link Database.readSpan} / {@link Transaction.readSpan}.
 */
export interface ReadSpanOptions {
  /** Byte offset relative to the start of the span (default: 0). */
  offset?: number;
  /** Maximum number of bytes to read (default: remaining bytes in span). */
  maxLength?: number;
}

/**
 * Summary statistics returned by {@link Database.blobsGc}.
 */
export interface BlobsGcStats {
  chunksCompacted: number;
  bytesReclaimed: number;
}

/**
 * Property value types supported by Lattice.
 */
export type PropertyValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | Float32Array
  | Span
  | PropertyValue[]
  | { [key: string]: PropertyValue };

/**
 * A node in the graph.
 */
export interface Node {
  /** Unique node identifier */
  id: bigint;
  /** Node labels */
  labels: string[];
  /** Node properties */
  properties: Record<string, PropertyValue>;
}

/**
 * An edge in the graph.
 */
export interface Edge {
  /** Unique edge identifier */
  id: bigint;
  /** Source node ID */
  sourceId: bigint;
  /** Target node ID */
  targetId: bigint;
  /** Edge type/label */
  type: string;
  /** Edge properties */
  properties: Record<string, PropertyValue>;
}

/**
 * Wrapper for property values.
 */
export class Value {
  constructor(public readonly value: PropertyValue) {}

  static null(): Value {
    return new Value(null);
  }

  static bool(v: boolean): Value {
    return new Value(v);
  }

  static int(v: number): Value {
    return new Value(v);
  }

  static float(v: number): Value {
    return new Value(v);
  }

  static string(v: string): Value {
    return new Value(v);
  }

  static bytes(v: Uint8Array): Value {
    return new Value(v);
  }

  static vector(v: Float32Array): Value {
    return new Value(v);
  }

  static span(v: Span): Value {
    return new Value(v);
  }
}

/**
 * Result of a Cypher query.
 */
export interface QueryResult {
  /** Column names */
  columns: string[];
  /** Result rows */
  rows: Record<string, PropertyValue>[];
}

/**
 * Durable stream record.
 */
export interface StreamRecord {
  sequence: bigint;
  kind: string;
  payload: PropertyValue;
}

/**
 * What a checkpoint did (see `Database.checkpoint`).
 */
export interface CheckpointStats {
  /** Pages written into the database file */
  pagesFlushed: number;
  /** How long the checkpoint took, in nanoseconds */
  durationNs: bigint;
  /** The log position the database file now holds */
  checkpointLsn: bigint;
  /** Whether the log (the -wal file) was emptied */
  walTruncated: boolean;
}

/**
 * What an online backup did (see `Database.backup`).
 */
export interface BackupStats {
  /** Total bytes written to the destination backup file */
  bytesCopied: bigint;
  /** Number of database pages copied */
  pagesCopied: number;
  /** Dirty/WAL pages flushed before copying */
  pagesFlushed: number;
  /** How long the backup took, in nanoseconds */
  durationNs: bigint;
}

/**
 * Result of a vector similarity search.
 */
export interface VectorSearchResult {
  /** Node ID */
  nodeId: bigint;
  /** Distance to query vector */
  distance: number;
  /** Optional full node data */
  node?: Node;
}

/**
 * Options for creating a node.
 */
export interface CreateNodeOptions {
  /** Node labels */
  labels?: string[];
  /** Node properties. A key whose value is null or undefined is left out, as in Cypher's CREATE. */
  properties?: Record<string, PropertyValue | undefined>;
}

/**
 * Options for deleting a node.
 */
export interface DeleteNodeOptions {
  /**
   * Also delete every relationship the node has, as Cypher's DETACH DELETE
   * does (default: false). Without it, deleting a node that has relationships
   * throws a LatticeError with code -17 (HasRelationships).
   */
  detach?: boolean;
}

/**
 * Options for creating an edge.
 */
export interface CreateEdgeOptions {
  /** Edge properties. A key whose value is null or undefined is left out. */
  properties?: Record<string, PropertyValue | undefined>;
}

/**
 * Options for declaring a scoped node vector index.
 */
export interface VectorIndexOptions {
  /** Distance metric (default: `'cosine'`) */
  metric?: 'cosine' | 'euclidean' | 'dot_product';
  /** Hot-tier quantization (`'sq8'` default, `'sq4'`, `'bq1'` for `dimensions >= 1024`, or `'f32'`) */
  quantization?: 'sq8' | 'sq4' | 'bq1' | 'f32';
  /** HNSW connections per node, 2..32 (default: 16) */
  m?: number;
  /** HNSW build candidate list size, 1..4096 (default: 200) */
  efConstruction?: number;
}

/**
 * Options for vector search.
 */
export interface VectorSearchOptions {
  /** Number of results */
  k?: number;
  /** HNSW ef parameter */
  efSearch?: number;
  /** Optional node label for searching a declared scoped `(label, property)` vector index */
  label?: string;
  /** Optional property name for searching a declared scoped `(label, property)` vector index */
  property?: string;
  /** Optional equality filter property pushed directly into HNSW search */
  filterProperty?: string;
  /** Expected value for `filterProperty` */
  filterValue?: PropertyValue;
}

/**
 * Options for declaring a full-text search index.
 */
export interface FtsIndexOptions {
  /** Apply Porter stemming (default: true) */
  stemming?: boolean;
  /** Split compound identifiers on snake_case / camelCase / digit boundaries (default: true) */
  splitIdentifiers?: boolean;
  /** Index positionless 3-byte trigrams for infix substring search (default: false; true when preset='code') */
  trigrams?: boolean;
  /** Filter language stop words (default: true) */
  removeStopWords?: boolean;
  /** Fold Latin/Greek accents, e.g. café -> cafe (default: true) */
  removeAccents?: boolean;
  /** Preset configuration (`'code'` enables `trigrams: true`) */
  preset?: 'default' | 'code';
}

/**
 * Options for full-text search.
 */
export interface FtsSearchOptions {
  /** Maximum results */
  limit?: number;
  /** Optional equality filter property pushed directly into BM25 TopK evaluation */
  filterProperty?: string;
  /** Expected value for `filterProperty` */
  filterValue?: PropertyValue;
}

/**
 * Seed specification for Personalized PageRank.
 */
export interface PprSeed {
  nodeId: bigint;
  weight?: number;
}

/**
 * Options for Forward-Push Local Personalized PageRank.
 */
export interface PprOptions {
  /** Random-walk continuation factor in (0, 1). Default: 0.85 */
  damping?: number;
  /** Residual push threshold. Default: 1e-4 */
  epsilon?: number;
  /** Maximum hop distance from any seed node. Default: 3 */
  maxHops?: number;
  /** Maximum ranked nodes returned. Default: 50 */
  maxResults?: number;
  /** Down-weight generic high-degree hub nodes. Default: false */
  penalizeHubs?: boolean;
}

/**
 * A node ranked by Personalized PageRank.
 */
export interface PprNode {
  nodeId: bigint;
  score: number;
  hop: number;
  isSeed: boolean;
}

/**
 * Options for one-call hybrid GraphRAG context retrieval.
 */
export interface ContextOptions {
  /** Full-text search query */
  query?: string;
  /** Optional vector query */
  queryVector?: Float32Array | number[];
  /** Explicit personalization seed node IDs */
  seeds?: bigint[];
  /** Restrict FTS seeding to a specific node label */
  ftsLabel?: string;
  /** Restrict FTS seeding to a specific property */
  ftsProperty?: string;
  /** Restrict vector seeding to a specific node label */
  vectorLabel?: string;
  /** Restrict vector seeding to a specific property */
  vectorProperty?: string;
  /** Generate a built-in hash embedding from `query` when `queryVector` is omitted */
  useHashEmbed?: boolean;
  /** PPR random-walk continuation factor in (0, 1). Default: 0.85 */
  damping?: number;
  /** PPR residual push threshold. Default: 1e-4 */
  epsilon?: number;
  /** Maximum graph hops explored by PPR. Default: 2 */
  maxHops?: number;
  /** Maximum entities packed into the context result. Default: 25 */
  maxNodes?: number;
  /** Token budget for the rendered prompt block. Default: 2000 */
  maxTokens?: number;
  /** Down-weight generic high-degree hub nodes during PPR. Default: true */
  penalizeHubs?: boolean;
  /** Exclude entities whose `valid_to` property is set */
  activeOnly?: boolean;
  /** Point-in-time temporal filter in epoch milliseconds */
  asOfMs?: number | bigint;
  /** Ebbinghaus recency half-life in milliseconds (0 = disabled) */
  recencyHalfLifeMs?: number | bigint;
  /** Reference epoch timestamp in ms for recency decay (defaults to `asOfMs` or `now`) */
  referenceTimeMs?: number | bigint;
  /** Optional timestamp property name; falls back to `updated_at`, `valid_from`, `created_at`, `timestamp` */
  recencyProperty?: string;
  /** Optional numeric node property (`int` or `float`) for importance weighting */
  importanceProperty?: string;
  /** Multiplier weight applied as `1 + importanceWeight * max(0, propValue)` */
  importanceWeight?: number;
  /** Generate query embedding locally via LatticeDB's built-in GGUF engine when `queryVector` is omitted */
  useLocalEmbed?: boolean;
  /** Optional local GGUF embedding model alias, path, or URL */
  embedModel?: string;
  /** Rerank retrieved candidate entities using LatticeDB's native GGUF cross-encoder engine */
  useLocalRerank?: boolean;
  /** Optional local GGUF cross-encoder reranker alias (`'ms-marco-minilm'`), path, or URL */
  rerankModel?: string;
  /** Optional string property name preferred when assembling candidate text for reranking */
  rerankProperty?: string;
  /** Lower bound of temporal interval overlap `[windowStartMs, windowEndMs]` in epoch ms */
  windowStartMs?: number | bigint;
  /** Upper bound of temporal interval overlap `[windowStartMs, windowEndMs]` in epoch ms */
  windowEndMs?: number | bigint;
  /** Restrict candidate nodes and PPR graph traversal strictly to nodes overlapping `[windowStartMs, windowEndMs]` */
  windowStrict?: boolean;
  /** Pre-filtered equality property pushed into FTS, HNSW, and PPR traversal (e.g. `'tenant_id'`) */
  filterProperty?: string;
  /** Expected value for `filterProperty` */
  filterValue?: PropertyValue;
}

/**
 * Result of O(1) keyed node upsert ({@link Transaction.upsertNodeByKey}).
 */
export interface UpsertNodeResult {
  nodeId: bigint;
  created: boolean;
}

/**
 * Options for SQL:2011 functional temporal relationship assertion ({@link Transaction.assertTemporalEdge}).
 */
export interface AssertTemporalEdgeOptions {
  sourceId: bigint;
  targetId: bigint;
  type: string;
  validFromMs: number | bigint;
  properties?: Record<string, PropertyValue>;
  /** Close active outgoing edges of `type` from `sourceId` to `validFromMs`. Default: true */
  supersedeActive?: boolean;
  /** Update existing active edge to `targetId` in place instead of creating a duplicate. Default: true */
  coalesceSameTarget?: boolean;
  /** Start-validity property name. Default: `'valid_from'` */
  validFromKey?: string;
  /** End-validity property name. Default: `'valid_to'` */
  validToKey?: string;
}

/**
 * Result of {@link Transaction.assertTemporalEdge}.
 */
export interface TemporalEdgeResult {
  edgeId: bigint;
  supersededCount: number;
}

/**
 * Invalidation mode for {@link Transaction.forgetClosure}.
 */
export type ForgetMode = 'hard_delete' | 'tombstone';

/**
 * Options for transitive provenance closure invalidation ({@link Transaction.forgetClosure}).
 */
export interface ForgetClosureOptions {
  /** `'tombstone'` (default) strips vectors/properties while keeping audit edges; `'hard_delete'` detach-deletes */
  mode?: ForgetMode;
  /** Outgoing owned-child edge types to follow (defaults to `['HAS_CHUNK']` when omitted) */
  childEdgeTypes?: string[];
  /** Incoming provenance edge types to follow (defaults to `['EVIDENCED_BY', 'DERIVED_FROM', 'COMPILED_FROM']` when omitted) */
  provenanceEdgeTypes?: string[];
  /** Optional non-vector identifier property to retain on tombstoned nodes (e.g. `'id'` or `'qid'`) */
  preserveProperty?: string;
  /** Optional labels to strip from tombstoned nodes */
  removeLabels?: string[];
  /** Optional epoch-ms deletion timestamp recorded as `deleted_at` in `'tombstone'` mode */
  timestampMs?: number | bigint;
}

/**
 * Summary statistics returned by {@link Transaction.forgetClosure}.
 */
export interface ForgetClosureStats {
  rootsProcessed: number;
  derivedAffected: number;
}

/**
 * Specification for batch relationship insertion via {@link Transaction.batchInsertEdges}.
 */
export interface BatchEdgeSpec {
  sourceId: bigint;
  targetId: bigint;
  type: string;
  properties?: Record<string, PropertyValue | undefined>;
}

/**
 * Resolution tier matched by {@link Transaction.resolveEntity}.
 */
export type EntityMatchKind = 'none' | 'exact' | 'alias' | 'fuzzy' | 'semantic' | 'created';

/**
 * Options for semantic & lexical entity resolution ({@link Transaction.resolveEntity}).
 */
export interface ResolveEntityOptions {
  /** Target entity label (e.g. `'Entity'`) */
  label: string;
  /** Candidate entity name or surface form */
  name: string;
  /** Canonical name property. Default: `'name'` */
  nameProperty?: string;
  /** Aliases list property (`null` or `''` disables). Default: `'aliases'` */
  aliasesProperty?: string | null;
  /** Optional scoped vector property name */
  vectorProperty?: string;
  /** Optional query embedding vector */
  queryVector?: Float32Array | number[];
  /** Maximum Levenshtein edit distance (0 disables fuzzy). Default: 2 */
  maxEditDistance?: number;
  /** Maximum vector distance threshold. Default: 0.15 */
  maxVectorDistance?: number;
  /** Use built-in hashEmbed for semantic fallback when `queryVector` is omitted */
  useHashEmbed?: boolean;
  /** Create canonical entity node when no match passes threshold. Default: true on writable txn */
  createIfMissing?: boolean;
  /** Append new surface form to `aliasesProperty` when matched via folded/fuzzy/semantic. Default: true */
  recordAlias?: boolean;
}

/**
 * Result of {@link Transaction.resolveEntity}.
 */
export interface ResolveEntityResult {
  found: boolean;
  created: boolean;
  nodeId: bigint;
  matchKind: EntityMatchKind;
  confidence: number;
}

/**
 * Hydrated entity in a retrieved GraphRAG context subgraph.
 */
export interface ContextNode {
  id: bigint;
  score: number;
  hop: number;
  isSeed: boolean;
  labels: string[];
  properties: Record<string, unknown>;
}

/**
 * Induced connecting relationship in a retrieved GraphRAG context subgraph.
 */
export interface ContextEdge {
  id: bigint;
  sourceId: bigint;
  targetId: bigint;
  type: string;
  properties: Record<string, unknown>;
}

/**
 * Budgeted GraphRAG context combining hybrid seeds, Local PPR, and induced edges.
 */
export interface ContextResult {
  nodes: ContextNode[];
  edges: ContextEdge[];
  text: string;
  estimatedTokens: number;
  truncated: boolean;
}

/**
 * Summary of mutations applied by {@link Database.mergeFork}.
 */
export interface MergeStats {
  nodesAdded: bigint;
  nodesModified: bigint;
  nodesDeleted: bigint;
  edgesAdded: bigint;
  edgesModified: bigint;
  edgesDeleted: bigint;
}

/**
 * Structured delta returned by {@link Database.diff}.
 */
export interface GraphDiff {
  is_empty: boolean;
  summary: {
    nodes_added: number;
    nodes_modified: number;
    nodes_deleted: number;
    edges_added: number;
    edges_modified: number;
    edges_deleted: number;
  };
  nodes_added: Array<Record<string, unknown>>;
  nodes_modified: Array<Record<string, unknown>>;
  nodes_deleted: Array<Record<string, unknown>>;
  edges_added: Array<Record<string, unknown>>;
  edges_modified: Array<Record<string, unknown>>;
  edges_deleted: Array<Record<string, unknown>>;
}

/**
 * Microsecond latency histogram summary inside {@link DatabaseMetrics}.
 */
export interface LatencyHistogramMetrics {
  count: number;
  sum_us: number;
  avg_us: number;
  p50_us: number;
  p95_us: number;
  p99_us: number;
  max_us: number;
  buckets?: Array<{ le_us: number | null; count: number }>;
}

/**
 * Recorded slow-query entry inside {@link DatabaseMetrics}.
 */
export interface SlowQueryEntry {
  id: number;
  timestamp_ms: number;
  duration_us: number;
  rows_returned: number;
  cache_hit: boolean;
  writes: boolean;
  failed: boolean;
  error_stage: string;
  cypher: string;
}

/**
 * Stream or AutoEmbedder consumer lag entry inside {@link DatabaseMetrics}.
 */
export interface StreamConsumerLag {
  stream: string;
  consumer: string;
  offset: number;
  last_sequence: number;
  lag: number;
}

/**
 * Structured engine observability snapshot returned by {@link Database.metrics}.
 */
export interface DatabaseMetrics {
  version: string;
  path: string;
  read_only: boolean;
  uptime_ms: number;
  timestamp_ms: number;
  graph: {
    nodes: number;
    edges: number;
  };
  storage: Record<string, number>;
  buffer_pool: Record<string, number>;
  wal: Record<string, number>;
  transactions: Record<string, number>;
  queries: Record<string, number>;
  latencies: {
    query: LatencyHistogramMetrics;
    commit: LatencyHistogramMetrics;
    checkpoint: LatencyHistogramMetrics;
    vector_search: LatencyHistogramMetrics;
    fts_search: LatencyHistogramMetrics;
    ppr: LatencyHistogramMetrics;
    context_retrieval: LatencyHistogramMetrics;
  };
  streams: {
    changefeed_retention: string;
    changefeed_oldest_sequence: number;
    changefeed_last_sequence: number;
    consumers: StreamConsumerLag[];
  };
  slow_queries: SlowQueryEntry[];
  [key: string]: unknown;
}

/**
 * API format for HTTP embedding services.
 */
export enum EmbeddingApiFormat {
  Ollama = 0,
  OpenAI = 1,
}

/**
 * Configuration for an HTTP embedding client.
 */
export interface EmbeddingConfig {
  /**
   * Full URL each request is POSTed to; nothing is appended to it. For
   * Ollama, "http://localhost:11434/api/embeddings"; for OpenAI,
   * "https://api.openai.com/v1/embeddings".
   */
  endpoint: string;
  /** Model name (default: "nomic-embed-text") */
  model?: string;
  /** API format (default: Ollama) */
  apiFormat?: EmbeddingApiFormat;
  /** API key for authentication (null for no auth) */
  apiKey?: string;
  /** Request timeout in milliseconds (0 = default 30s) */
  timeoutMs?: number;
}

/**
 * Options for incremental directory, codebase, and Markdown vault indexing.
 */
export interface IndexOptions {
  /** Skip files exceeding this byte count (0 / undefined = default 2 MiB) */
  maxFileBytes?: number;
  /** Target maximum character count per Section chunk (0 / undefined = default 1600) */
  chunkMaxChars?: number;
  /** Prune Document/Section/Symbol nodes deleted on disk (default: true) */
  pruneDeleted?: boolean;
  /** Respect root .gitignore patterns if present (default: true) */
  respectGitignore?: boolean;
  /** Compute zero-model deterministic hash embeddings on Section(embedding) */
  useHashEmbed?: boolean;
  /** Compute native local GGUF embeddings on Section(embedding) */
  useLocalEmbed?: boolean;
  /** Model alias ('bge-small', 'minilm'), 'hf://...', or local '.gguf' path */
  embedModel?: string;
  /** Hash embedding dimensions when useHashEmbed is true (default: 128) */
  hashEmbedDims?: number;
}

/**
 * Summary statistics returned by {@link Database.indexDirectory}.
 */
export interface IndexStats {
  filesScanned: number;
  filesAdded: number;
  filesUpdated: number;
  filesUnchanged: number;
  filesDeleted: number;
  filesSkipped: number;
  sectionsCreated: number;
  symbolsCreated: number;
  linksCreated: number;
  embeddingsComputed: number;
  durationNs: number;
}

/**
 * Options for incremental multi-level Leiden community hierarchy materialization.
 */
export interface HierarchyOptions {
  /** Number of hierarchy levels (`1..4`). Default: 2 */
  levels?: number;
  /** Leiden modularity resolution at level 0. Default: 1.0 */
  baseResolution?: number;
  /** Multiplicative coarsening factor per level. Default: 0.35 */
  resolutionScale?: number;
  /** Optional target node label (`undefined` = all non-Community labels) */
  label?: string;
  /** Optional target relationship type (`undefined` = all relationship types) */
  relationshipType?: string;
  /** Maximum PageRank-ordered core entities per community summary. Default: 8 */
  summaryMaxEntities?: number;
  /** Skip unchanged communities via `__lattice_changes` changefeed tracking. Default: true */
  incremental?: boolean;
}

/**
 * Summary statistics returned by {@link Database.refreshHierarchy}.
 */
export interface HierarchyStats {
  levelsBuilt: number;
  communitiesCreated: number;
  communitiesUpdated: number;
  communitiesUnchanged: number;
  communitiesRemoved: number;
  modularity: number;
}

/**
 * Header and block metadata decoded from an `LSD1` snapshot delta.
 */
export interface SnapshotDeltaInfo {
  isEncrypted: boolean;
  isBootstrap: boolean;
  headerSize: number;
  blockSize: number;
  baseBlocks: number;
  targetBlocks: number;
  changedBlocks: number;
  unchangedBlocks: number;
  /** 32-character lowercase hexadecimal database/vault identifier */
  dbId: string;
  deltaBytes: number;
  targetFileBytes: number;
  expectedTargetCrc32c: number;
  deltaCrc32c: number;
  savingsRatio: number;
}

/**
 * Options for unified multi-field `BM25F`, hybrid RRF, and graph-aware search ({@link Database.search}).
 */
export interface SearchOptions {
  label?: string;
  limit?: number;
  fields?: Record<string, number> | string[];
  autoFieldWeights?: boolean;
  enableLexical?: boolean;
  enableBm25f?: boolean;
  proximityBoost?: number;
  proximityWindow?: number;
  minShouldMatch?: number;
  quorumMinTerms?: number;
  fuzzyFallback?: boolean;
  prefixLastToken?: boolean;
  enableVector?: boolean;
  vectorProperty?: string;
  queryVector?: Float32Array | number[];
  useLocalEmbed?: boolean;
  embedModel?: string;
  useHashEmbed?: boolean;
  rrfK?: number;
  lexicalWeight?: number;
  vectorWeight?: number;
  scoreCalibrationWeight?: number;
  useLocalRerank?: boolean;
  rerankModel?: string;
  rerankProperty?: string;
  authorityWeight?: number;
  authorityEdge?: string;
  parentEdge?: string;
  parentIncoming?: boolean;
  maxPerParent?: number;
  mmrLambda?: number;
  filterProperty?: string;
  filterValue?: PropertyValue;
  filterMin?: PropertyValue;
  filterMax?: PropertyValue;
  filterMinInclusive?: boolean;
  filterMaxInclusive?: boolean;
  filterIn?: PropertyValue[];
  highlightProperty?: string;
}

/**
 * Ranked hit returned by {@link Database.search}.
 */
export interface SearchHit {
  rank: number;
  nodeId: bigint;
  score: number;
  lexicalScore: number;
  vectorDistance: number | null;
  snippet: string | null;
}
