/**
 * Type definitions, error classes, and constants for `@hajewski/latticedb-wasm`.
 */

import type { StorageAdapter, VirtualFileSystem } from './wasi.js';

/**
 * Error codes matching `lattice_error` in `include/lattice.h`.
 */
export const LatticeErrorCode = {
  Ok: 0,
  Error: -1,
  IoError: -2,
  Corruption: -3,
  NotFound: -4,
  AlreadyExists: -5,
  InvalidArg: -6,
  TxnAborted: -7,
  LockTimeout: -8,
  ReadOnly: -9,
  Full: -10,
  VersionMismatch: -11,
  Checksum: -12,
  OutOfMemory: -13,
  Unsupported: -14,
  ValueTooLarge: -15,
  DatabaseLocked: -16,
  HasRelationships: -17,
  ConfigMismatch: -18,
  NeedsNewerWriter: -19,
} as const;

export type LatticeErrorCode = (typeof LatticeErrorCode)[keyof typeof LatticeErrorCode];

/**
 * Query execution failure stage matching `lattice_query_error_stage`.
 */
export const QueryErrorStage = {
  None: 0,
  Parse: 1,
  Semantic: 2,
  Plan: 3,
  Execution: 4,
} as const;

export type QueryErrorStage = (typeof QueryErrorStage)[keyof typeof QueryErrorStage];

/**
 * Source span location for a Cypher query error.
 */
export interface QueryErrorLocation {
  line: number;
  column: number;
  length: number;
}

/**
 * Base error thrown by LatticeDB WebAssembly operations.
 */
export class LatticeError extends Error {
  readonly code: LatticeErrorCode;

  constructor(message: string, code: LatticeErrorCode) {
    super(message);
    this.name = 'LatticeError';
    this.code = code;
  }
}

/**
 * Rich Cypher query diagnostic error including failure stage and source location.
 */
export class LatticeQueryError extends LatticeError {
  readonly stage: QueryErrorStage;
  readonly diagnosticCode?: string;
  readonly location?: QueryErrorLocation;

  constructor(
    message: string,
    code: LatticeErrorCode,
    stage: QueryErrorStage,
    diagnosticCode?: string,
    location?: QueryErrorLocation
  ) {
    super(message, code);
    this.name = 'LatticeQueryError';
    this.stage = stage;
    this.diagnosticCode = diagnosticCode;
    this.location = location;
  }
}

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
 * Summary statistics returned by {@link Database.blobsGc}.
 */
export interface BlobsGcStats {
  chunksCompacted: number;
  bytesReclaimed: number;
}

/**
 * Property and parameter value types supported by LatticeDB.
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
 * Explicit value wrapper allowing disambiguation between integer and floating-point JS numbers.
 */
export class Value {
  readonly value: PropertyValue;
  readonly explicitKind?: 'int' | 'float';

  constructor(value: PropertyValue, explicitKind?: 'int' | 'float') {
    this.value = value;
    this.explicitKind = explicitKind;
  }

  static null(): Value {
    return new Value(null);
  }

  static bool(v: boolean): Value {
    return new Value(v);
  }

  static int(v: number | bigint): Value {
    return new Value(typeof v === 'bigint' ? v : Math.trunc(v), 'int');
  }

  static float(v: number): Value {
    return new Value(v, 'float');
  }

  static string(v: string): Value {
    return new Value(v);
  }

  static bytes(v: Uint8Array): Value {
    return new Value(v);
  }

  static span(v: Span): Value {
    return new Value(v);
  }

  static vector(v: Float32Array | number[]): Value {
    return new Value(v instanceof Float32Array ? v : new Float32Array(v));
  }
}

/**
 * Result of executing a Cypher query.
 */
export interface QueryResult<TRow = Record<string, PropertyValue>> {
  columns: string[];
  rows: TRow[];
}

export type VectorMetric = 'cosine' | 'euclidean' | 'dot_product';
export type SyncMode = 'full' | 'normal';
export type CheckpointMode = 'passive' | 'full' | 'truncate';
export type ChangefeedRetention = 'all' | 'off' | `last:${number}` | `age:${string}`;

/**
 * Options for declaring a scoped node vector index.
 */
export interface VectorIndexOptions {
  /** Distance metric (default: `'cosine'`) */
  metric?: VectorMetric;
  /** HNSW connections per node, 2..32 (default: 16) */
  m?: number;
  /** HNSW build candidate list size, 1..4096 (default: 200) */
  efConstruction?: number;
}

/**
 * Options for direct HNSW vector similarity search.
 */
export interface VectorSearchOptions {
  /** Number of nearest neighbors to return (default: 10) */
  k?: number;
  /** HNSW ef_search candidate width (default: 0 = engine default) */
  efSearch?: number;
  /** Scoped vector index node label */
  label?: string;
  /** Scoped vector index property name */
  property?: string;
}

/**
 * Nearest-neighbor entry returned by `db.vectorSearch()`.
 */
export interface VectorSearchResult {
  nodeId: bigint;
  distance: number;
}

/**
 * Options for direct BM25 full-text search.
 */
export interface FtsSearchOptions {
  /** Maximum results to return (default: 10) */
  limit?: number;
  /** Enable Levenshtein fuzzy matching when > 0 */
  fuzzyMaxDistance?: number;
  /** Minimum term length for fuzzy expansion */
  fuzzyMinTermLength?: number;
}

/**
 * Scored BM25 document match returned by `db.ftsSearch()`.
 */
export interface FtsSearchResult {
  nodeId: bigint;
  score: number;
}

/**
 * Weighted personalization seed for Forward-Push Personalized PageRank.
 */
export interface PprSeed {
  nodeId: bigint | number;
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
 * Options for one-call hybrid GraphRAG context retrieval (`db.retrieveContext()`).
 */
export interface ContextOptions {
  /** Full-text search query */
  query?: string;
  /** Optional query embedding vector */
  queryVector?: Float32Array | number[];
  /** Explicit personalization seed node IDs */
  seeds?: Array<bigint | number>;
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
  /** Reference epoch timestamp in ms for recency decay */
  referenceTimeMs?: number | bigint;
  /** Optional timestamp property name for recency decay */
  recencyProperty?: string;
  /** Optional numeric node property for importance weighting */
  importanceProperty?: string;
  /** Importance multiplier weight */
  importanceWeight?: number;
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
 * Options for multi-level Leiden community hierarchy materialization (`db.refreshHierarchy()`).
 */
export interface HierarchyOptions {
  /** Number of hierarchy levels to build (`1..4`, default: `2`). */
  levels?: number;
  /** Base Leiden resolution at level 0 (`0` = engine default `1.0`). */
  baseResolution?: number;
  /** Resolution scaling factor per macro level (`0` = engine default `0.35`). */
  resolutionScale?: number;
  /** Restrict clustering to a single node label (default: all non-`Community` labels). */
  label?: string;
  /** Restrict clustering to a single relationship type (default: all relationship types). */
  relationshipType?: string;
  /** Maximum top entities included in auto-generated extractive summaries (`0` = default `8`). */
  summaryMaxEntities?: number;
  /** Skip unchanged communities via `__lattice_changes` (default: `true`). */
  incremental?: boolean;
  /** Force a full non-incremental rebuild when `true` (overrides `incremental`). */
  disableIncremental?: boolean;
}

/**
 * Execution summary returned by `db.refreshHierarchy()`.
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
 * Metadata and integrity checksums decoded from an `LSD1` binary snapshot delta.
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
  dbId: Uint8Array;
  deltaBytes: bigint;
  targetFileBytes: bigint;
  expectedTargetCrc32c: number;
  deltaCrc32c: number;
  savingsRatio: number;
}

/**
 * Summary of mutations applied by `db.mergeFork(fork)`.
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
 * Structured delta returned by `fork.diff(base)`.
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
 * Checkpoint execution statistics returned by `db.checkpoint()`.
 */
export interface CheckpointStats {
  pagesFlushed: number;
  durationNs: bigint;
  checkpointLsn: bigint;
  walTruncated: boolean;
}

/**
 * Structured observability metrics snapshot returned by `db.metrics()`.
 */
export interface DatabaseMetrics {
  version: string;
  path: string;
  read_only: boolean;
  graph: {
    nodes: number;
    edges: number;
  };
  storage: Record<string, number>;
  buffer_pool: Record<string, number>;
  wal: Record<string, number>;
  transactions: Record<string, number>;
  queries: Record<string, number>;
  [key: string]: unknown;
}

/**
 * Accepted inputs for loading the `lattice.wasm` binary across Node, Browsers, and Edge Workers.
 */
export type WasmSource =
  | string
  | URL
  | Uint8Array
  | ArrayBuffer
  | WebAssembly.Module
  | Response
  | Promise<Response>;

/**
 * Options for initializing a `LatticeWasmRuntime` instance.
 */
export interface WasmInitOptions {
  /**
   * Custom `lattice.wasm` URL, `ArrayBuffer`, `Uint8Array`, `Response`, or precompiled
   * `WebAssembly.Module` (e.g. Cloudflare Workers `import wasm from '@hajewski/latticedb-wasm/lattice.wasm'`).
   * Omit to auto-load the bundled `wasm/lattice.wasm`.
   */
  wasm?: WasmSource;
  /** Custom WASI virtual filesystem instance. */
  vfs?: VirtualFileSystem;
  /** Instantiate an isolated WASM linear memory + virtual filesystem instead of sharing the default runtime. */
  isolated?: boolean;
  /** Optional hook receiving stdout writes from the WASM module. */
  onStdout?: (text: string) => void;
  /** Optional hook receiving stderr writes from the WASM module. */
  onStderr?: (text: string) => void;
}

/**
 * Options for opening or deserializing a `LatticeDatabase` in WebAssembly.
 */
export interface WasmOpenOptions extends WasmInitOptions {
  /** Create database if it does not exist (defaults to `!readOnly`). */
  create?: boolean;
  /** Open database in read-only mode (default: `false`). */
  readOnly?: boolean;
  /** Buffer pool cache size in megabytes (default: `16` MB for WASM/Edge compatibility). */
  cacheSizeMb?: number;
  /** Database page size in bytes (default: `4096`). */
  pageSize?: number;
  /** Enable write-ahead logging for file-backed virtual FS databases (default: `true`). */
  enableWal?: boolean;
  /** Create a global vector index if the database has none (default: `false`). */
  enableVectors?: boolean;
  /** Global vector index dimensions when `enableVectors` is enabled (default: `128`). */
  vectorDimensions?: number;
  /** Distance metric for the global vector index. */
  vectorMetric?: VectorMetric;
  /** HNSW `M` parameter for a new global vector index (`2..32`). */
  vectorM?: number;
  /** HNSW `ef_construction` parameter for a new global vector index (`1..4096`). */
  vectorEfConstruction?: number;
  /** Commit sync mode (`'full'` or `'normal'`). */
  syncMode?: SyncMode;
  /** Changefeed retention policy (`'all'`, `'off'`, `'last:<n>'`, or `'age:<dur>'`). */
  changefeedRetention?: ChangefeedRetention;
  /**
   * Pluggable persistence adapter (`MemoryStorageAdapter`, `IndexedDBStorageAdapter`,
   * `OpfsStorageAdapter`, or custom `StorageAdapter`) for persisting `.ltdb` bytes across reloads.
   */
  storage?: StorageAdapter;
  /** Override the key used inside `storage` (defaults to the normalized database `path`). */
  storageKey?: string;
  /**
   * How 64-bit Cypher integers are returned by `db.query()`:
   * - `'bigint'` (default, matching `@hajewski/latticedb`)
   * - `'number'` (converts safe integers to JS `number`, keeping out-of-range values as `bigint`)
   */
  intMode?: 'bigint' | 'number';
}

/**
 * Tokenization, Porter stemming, identifier splitting, and 3-byte trigram options
 * when declaring a full-text search index.
 */
export interface FtsIndexOptions {
  /** Named analyzer preset: `'code'` enables `trigrams: true` alongside identifier sub-tokens & stemming. */
  preset?: 'default' | 'prose' | 'code';
  /** Enable Porter stemming (default: `true`). */
  stemming?: boolean;
  /** Split `snake_case`, `camelCase`, `ACRONYMWord`, and multi-letter/digit tokens (default: `true`). */
  splitIdentifiers?: boolean;
  /** Index 3-byte positionless substring trigrams + plain-term fallback (default: `false`, or `true` when `preset === 'code'`). */
  trigrams?: boolean;
  /** Filter common English stop words (default: `true`). */
  stopWords?: boolean;
  /** Fold Latin accents, e.g. `café` -> `cafe` (default: `true`). */
  removeAccents?: boolean;
}
