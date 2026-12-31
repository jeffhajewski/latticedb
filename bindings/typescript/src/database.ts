/**
 * Database class for Lattice TypeScript bindings.
 */

import type { AutoEmbedder, AutoEmbedderOptions } from './auto_embed';
import { Transaction } from './transaction';
import {
  QueryResult,
  VectorSearchResult,
  PropertyValue,
  VectorIndexOptions,
  VectorSearchOptions,
  FtsIndexOptions,
  FtsSearchOptions,
  StreamRecord,
  CheckpointStats,
  BackupStats,
  MergeStats,
  GraphDiff,
  DatabaseMetrics,
  PprSeed,
  PprOptions,
  PprNode,
  ContextOptions,
  ContextResult,
  IndexOptions,
  IndexStats,
  HierarchyOptions,
  HierarchyStats,
  SnapshotDeltaInfo,
  SearchOptions,
  SearchHit,
} from './types';
import {
  getFFI,
  LatticeFFI,
  LatticeError,
  LatticeErrorCode,
  DatabaseHandle,
  SyncMode,
  VectorMetric,
  VectorQuantization,
  ChangefeedRetention,
  ChangefeedStatus,
  LatticeChangesTrimmedError,
  CheckpointMode,
} from './ffi';

/**
 * Options for opening a database.
 */
export interface DatabaseOptions {
  /** Create database if it doesn't exist */
  create?: boolean;
  /** Open in read-only mode */
  readOnly?: boolean;
  /**
   * Cache size in megabytes. Unset, the LATTICE_BUFFER_POOL_MB environment
   * variable decides if it is set, else 100; a size given here wins over it.
   */
  cacheSizeMb?: number;
  /** Log every commit so it survives a crash (default: true). Transactions work either way. */
  enableWal?: boolean;
  /**
   * Accepted for compatibility. Queries and the other methods here read edges
   * from storage either way, so it does not change their speed or results.
   */
  enableAdjacencyCache?: boolean;
  /**
   * Create a vector index if the database has none. A database that already
   * has one opens with it whatever this says.
   */
  enableVectors?: boolean;
  /** @deprecated Use enableVectors instead. */
  enableVector?: boolean;
  /**
   * Vector dimensions when enableVectors is set (default: 128). It must match
   * the index the file records, if it has one; 0 takes the file's.
   */
  vectorDimensions?: number;
  /**
   * Take a lock on the file so two processes cannot tread on each other
   * (default: true). A read-write handle takes it exclusively and a read-only
   * handle shares it, so opening throws rather than waiting. Turn this off only
   * where locking does not work, such as some network filesystems; it does not
   * make concurrent access safe.
   */
  lock?: boolean;
  /**
   * When a commit waits for the disk. `'full'` syncs the log on every commit,
   * so a commit that has returned survives a power cut. `'normal'` hands the
   * commit to the operating system and returns: it survives the process being
   * killed, but a power cut or OS crash can lose the most recent commits.
   * Unset uses the LATTICE_SYNC_MODE environment variable, else full.
   */
  syncMode?: SyncMode;
  /**
   * On macOS, whether syncs ask the drive to flush its cache (F_FULLFSYNC).
   * No effect elsewhere. Unset uses LATTICE_FULL_FSYNC, else off.
   */
  fullFsync?: boolean;
  /**
   * How a new vector index measures distance: `'cosine'` (1 - cos, vectors
   * stored at unit length), `'euclidean'` (L2 distance) or `'dot_product'`
   * (negative dot product). Unset means the file's, or cosine.
   */
  vectorMetric?: VectorMetric;
  /**
   * Hot-tier quantization for a new vector index: `'sq8'` (default), `'sq4'`,
   * `'bq1'` (requires `vectorDimensions >= 1024`), or `'f32'`.
   */
  vectorQuantization?: VectorQuantization;
  /** HNSW connections per node for a new index, 2..32. Unset: the file's, or 16. */
  vectorM?: number;
  /** HNSW build candidate list size for a new index, 1..4096. Unset: the file's, or 200. */
  vectorEfConstruction?: number;
  /**
   * How much of the changefeed (see {@link Database.changes}) to keep:
   * `'all'`, `'off'`, `'last:<events>'` or `'age:<duration>'` such as
   * `'age:7d'`. The file records its policy. Unset keeps the file's, which is
   * `'all'` unless something set another (for a new database, the
   * LATTICE_CHANGEFEED_RETENTION environment variable). A value set here
   * replaces the file's policy when the database is opened for writing; a
   * read-only open never changes it. Retention drops the oldest events at
   * checkpoints; {@link Database.trimChangefeed} applies it at once.
   */
  changefeedRetention?: ChangefeedRetention;
  /**
   * Secret or passphrase for XChaCha20-Poly1305 encrypted-at-rest database
   * vaults. Unset falls back to the LATTICE_ENCRYPTION_KEY environment
   * variable when set, else opens unencrypted.
   */
  encryptionKey?: string;
}

/**
 * Lattice database connection.
 *
 * @example
 * ```typescript
 * const db = new Database('knowledge.db', { create: true });
 * await db.open();
 *
 * await db.write(async (txn) => {
 *   const nodeId = await txn.createNode({ labels: ['Person'], properties: { name: 'Alice' } });
 * });
 *
 * const result = await db.query('MATCH (n:Person) RETURN n.name');
 * console.log(result.rows);
 *
 * await db.close();
 * ```
 */
export class Database {
  private readonly path: string;
  private readonly options: DatabaseOptions;
  private ffi: LatticeFFI | null = null;
  private dbHandle: DatabaseHandle | null = null;
  private closed = false;

  /**
   * Create a new database connection.
   *
   * @param path - Path to the database file
   * @param options - Database options
   */
  constructor(path: string, options: DatabaseOptions = {}) {
    this.path = path;
    this.options = {
      create: false,
      readOnly: false,
      enableWal: true,
      enableAdjacencyCache: false,
      enableVector: false,
      vectorDimensions: 128,
      lock: true,
      ...options,
    };
  }

  /**
   * Return the whole database as bytes.
   *
   * The result is a database file. Write it anywhere and it opens, or hand it
   * to {@link deserialize}. This is what makes it practical to keep many small
   * databases in object storage: upload the bytes with whatever client you
   * already use.
   *
   * Pending writes are folded in first, so the bytes need no write-ahead log
   * beside them. Throws if a transaction is open, because bytes captured while
   * writes land underneath them are torn.
   */
  serialize(): Uint8Array {
    if (this.dbHandle === null || this.ffi === null) {
      throw new LatticeError('Database is not open', LatticeErrorCode.Error);
    }
    return this.ffi.serialize(this.dbHandle);
  }

  /**
   * Open the database connection.
   */
  async open(): Promise<void> {
    if (this.dbHandle !== null) {
      return;
    }

    const envEncryptionKey =
      process.env.LATTICE_ENCRYPTION_KEY && process.env.LATTICE_ENCRYPTION_KEY.length > 0
        ? process.env.LATTICE_ENCRYPTION_KEY
        : undefined;

    this.ffi = getFFI();
    this.dbHandle = this.ffi.open(this.path, {
      create: this.options.create,
      readOnly: this.options.readOnly,
      cacheSizeMb: this.options.cacheSizeMb,
      enableWal: this.options.enableWal,
      enableAdjacencyCache: this.options.enableAdjacencyCache,
      enableVectors: this.options.enableVectors,
      enableVector: this.options.enableVector,
      vectorDimensions: this.options.vectorDimensions,
      lock: this.options.lock,
      syncMode: this.options.syncMode,
      fullFsync: this.options.fullFsync,
      vectorMetric: this.options.vectorMetric,
      vectorQuantization: this.options.vectorQuantization,
      vectorM: this.options.vectorM,
      vectorEfConstruction: this.options.vectorEfConstruction,
      changefeedRetention: this.options.changefeedRetention,
      encryptionKey: this.options.encryptionKey ?? envEncryptionKey,
    });
  }

  /**
   * Close the database connection.
   */
  async close(): Promise<void> {
    if (this.closed || this.dbHandle === null || this.ffi === null) {
      return;
    }
    try {
      this.ffi.close(this.dbHandle);
    } catch (error) {
      if (error instanceof LatticeError && error.code === LatticeErrorCode.IoError) {
        this.dbHandle = null;
        this.closed = true;
      }
      throw error;
    }
    this.dbHandle = null;
    this.closed = true;
  }

  /**
   * Execute a read-only transaction.
   *
   * @param fn - Transaction function
   * @returns Result of the transaction function
   */
  async read<T>(fn: (txn: Transaction) => Promise<T>): Promise<T> {
    this.ensureOpen();
    const txnHandle = this.ffi!.begin(this.dbHandle!, true);
    const txn = new Transaction(this.ffi!, txnHandle, true, this.dbHandle!);
    try {
      const result = await fn(txn);
      return result;
    } finally {
      txn.rollback();
    }
  }

  /**
   * Execute a read-write transaction.
   *
   * @param fn - Transaction function
   * @returns Result of the transaction function
   */
  async write<T>(fn: (txn: Transaction) => Promise<T>): Promise<T> {
    if (this.options.readOnly) {
      throw new Error('Cannot write to a read-only database');
    }
    this.ensureOpen();
    const txnHandle = this.ffi!.begin(this.dbHandle!, false);
    const txn = new Transaction(this.ffi!, txnHandle, false, this.dbHandle!);
    try {
      const result = await fn(txn);
      txn.commit();
      return result;
    } catch (error) {
      txn.rollback();
      throw error;
    }
  }

  /**
   * Execute a Cypher query.
   *
   * @param cypher - Cypher query string
   * @param parameters - Query parameters
   * @returns Query results
   */
  async query(
    cypher: string,
    parameters?: Record<string, PropertyValue>
  ): Promise<QueryResult> {
    this.ensureOpen();
    const ffi = this.ffi!;

    if (ffi.hasPackedQuery()) {
      return ffi.databaseQueryPackedAsync(this.dbHandle!, cypher, parameters);
    }

    // Prepare query
    const query = ffi.queryPrepare(this.dbHandle!, cypher);
    try {
      // Bind parameters
      if (parameters) {
        for (const [name, value] of Object.entries(parameters)) {
          if (value instanceof Float32Array) {
            ffi.queryBindVector(query, name, value);
          } else {
            ffi.queryBind(query, name, value);
          }
        }
      }

      // A read-only transaction cannot run CREATE, SET, DELETE, MERGE, or
      // REMOVE, and a read-write one takes the single writer slot, which
      // would stop concurrent reads. Ask the query which it needs.
      const writes = ffi.queryWrites(query);
      const txnHandle = ffi.begin(this.dbHandle!, !writes);
      let settled = false;
      try {
        const result = ffi.queryExecute(query, txnHandle);
        let resultReleased = false;
        try {
          // Read columns
          const columnCount = ffi.resultColumnCount(result);
          const columns: string[] = [];
          for (let i = 0; i < columnCount; i++) {
            columns.push(ffi.resultColumnName(result, i));
          }

          // Read rows
          const rows: Record<string, PropertyValue>[] = [];
          while (ffi.resultNext(result)) {
            const row: Record<string, PropertyValue> = {};
            for (let i = 0; i < columnCount; i++) {
              row[columns[i]!] = ffi.resultGet(result, i) as PropertyValue;
            }
            rows.push(row);
          }

          // Every value is copied out above, so the result can be released
          // before the transaction is resolved.
          ffi.resultFree(result);
          resultReleased = true;

          if (writes) {
            // Rolling back in `finally` would discard the write.
            ffi.commit(txnHandle);
            settled = true;
          }

          return { columns, rows };
        } finally {
          if (!resultReleased) {
            ffi.resultFree(result);
          }
        }
      } finally {
        // Still open means a read, or a query that failed. Both roll back.
        if (!settled) {
          ffi.rollback(txnHandle);
        }
      }
    } finally {
      ffi.queryFree(query);
    }
  }

  /**
   * Return every node id that currently carries `label`.
   *
   * An unknown label is not an error and yields an empty array.
   */
  async getNodesByLabel(label: string): Promise<bigint[]> {
    this.ensureOpen();
    return this.ffi!.getNodesByLabel(this.dbHandle!, label);
  }

  async createNodePropertyIndex(label: string, property: string): Promise<void> {
    this.ensureOpen();
    this.ffi!.createNodePropertyIndex(this.dbHandle!, label, property);
  }

  async dropNodePropertyIndex(label: string, property: string): Promise<void> {
    this.ensureOpen();
    this.ffi!.dropNodePropertyIndex(this.dbHandle!, label, property);
  }

  async createEdgePropertyIndex(edgeType: string, property: string): Promise<void> {
    this.ensureOpen();
    this.ffi!.createEdgePropertyIndex(this.dbHandle!, edgeType, property);
  }

  async dropEdgePropertyIndex(edgeType: string, property: string): Promise<void> {
    this.ensureOpen();
    this.ffi!.dropEdgePropertyIndex(this.dbHandle!, edgeType, property);
  }

  async readStream(
    stream: string,
    options: { afterSequence?: bigint; limit?: number; timeoutMs?: number } = {}
  ): Promise<StreamRecord[]> {
    this.ensureOpen();
    const afterSequence = options.afterSequence ?? BigInt(0);
    const limit = options.limit ?? 100;
    const timeoutMs = options.timeoutMs ?? 0;
    if (timeoutMs > 0) {
      // A wait runs off the event loop; a plain read is quicker done inline.
      return this.ffi!.readStreamAsync(this.dbHandle!, stream, afterSequence, limit, timeoutMs);
    }
    return this.ffi!.readStream(this.dbHandle!, stream, afterSequence, limit, 0);
  }

  async getStreamOffset(stream: string, consumer: string): Promise<bigint | null> {
    this.ensureOpen();
    return this.ffi!.getStreamOffset(this.dbHandle!, stream, consumer);
  }

  /**
   * Read graph changefeed records from `__lattice_changes`: up to `limit`
   * records with a sequence greater than `afterSequence`, oldest first.
   * `afterSequence: 0n` reads from the oldest event held.
   *
   * Throws {@link LatticeChangesTrimmedError} when retention or a trim has
   * dropped the events after `afterSequence` (the reader has missed changes),
   * and a `LatticeError` with code `Unsupported` when the policy is `'off'`.
   */
  async changes(
    options: { afterSequence?: bigint; limit?: number; timeoutMs?: number } = {}
  ): Promise<StreamRecord[]> {
    try {
      return await this.readStream('__lattice_changes', options);
    } catch (err) {
      if (err instanceof LatticeError && err.code === LatticeErrorCode.NotFound) {
        throw new LatticeChangesTrimmedError(
          `the changefeed no longer holds the events after sequence ${options.afterSequence ?? 0}: ` +
            'its retention policy or a trim dropped them'
        );
      }
      if (err instanceof LatticeError && err.code === LatticeErrorCode.Unsupported) {
        throw new LatticeError("the changefeed is off (changefeedRetention: 'off')", err.code);
      }
      throw err;
    }
  }

  /** The changefeed's retention policy and the events it holds. */
  async changefeedStatus(): Promise<ChangefeedStatus> {
    this.ensureOpen();
    return this.ffi!.changefeedStatus(this.dbHandle!);
  }

  /**
   * Apply the changefeed's retention policy in full now (checkpoints apply it
   * a bounded number of events at a time) and make that durable. Returns the
   * number of events dropped. Throws a `LatticeError` with code `LockTimeout`
   * while a write transaction is open.
   */
  async trimChangefeed(): Promise<bigint> {
    this.ensureOpen();
    return this.ffi!.trimChangefeed(this.dbHandle!);
  }

  /**
   * Search for similar vectors.
   *
   * @param vector - Query vector
   * @param options - Search options
   * @returns Search results
   * @throws LatticeError with code -14 (Unsupported) if the database was
   *   created without a vector index
   */
  async vectorSearch(
    vector: Float32Array,
    options?: VectorSearchOptions
  ): Promise<VectorSearchResult[]> {
    this.ensureOpen();
    const ffi = this.ffi!;
    const k = options?.k ?? 10;
    const efSearch = options?.efSearch ?? 0;
    const hasLabel = options?.label !== undefined;
    const hasProp = options?.property !== undefined;
    const hasFilter = options?.filterProperty !== undefined;
    if (!hasFilter && options?.filterValue !== undefined) {
      throw new TypeError('filterProperty is required when filterValue is provided');
    }
    if (hasFilter) {
      if (!hasLabel && hasProp) {
        throw new TypeError('label is required when property is provided');
      }
    } else if (hasLabel !== hasProp) {
      throw new TypeError('label and property must be provided together or both omitted');
    }

    const resultHandle = hasFilter
      ? ffi.vectorSearchFiltered(
          this.dbHandle!,
          options!.label ?? null,
          options!.property ?? null,
          vector,
          k,
          efSearch,
          options!.filterProperty!,
          options!.filterValue ?? null
        )
      : hasLabel
        ? ffi.vectorSearchIndex(
            this.dbHandle!,
            options!.label!,
            options!.property!,
            vector,
            k,
            efSearch
          )
        : ffi.vectorSearch(this.dbHandle!, vector, k, efSearch);
    try {
      const count = ffi.vectorResultCount(resultHandle);
      const results: VectorSearchResult[] = [];
      for (let i = 0; i < count; i++) {
        const r = ffi.vectorResultGet(resultHandle, i);
        results.push({ nodeId: r.nodeId, distance: r.distance });
      }
      return results;
    } finally {
      ffi.vectorResultFree(resultHandle);
    }
  }

  /**
   * Pre-filtered HNSW vector similarity search.
   */
  async vectorSearchFiltered(
    vector: Float32Array,
    filterProperty: string,
    filterValue: PropertyValue,
    options?: Omit<VectorSearchOptions, 'filterProperty' | 'filterValue'>
  ): Promise<VectorSearchResult[]> {
    return this.vectorSearch(vector, {
      ...options,
      filterProperty,
      filterValue,
    });
  }

  /**
   * Declare a scoped HNSW + SQ8/f32 vector index over one `(label, property)` pair.
   */
  async createNodeVectorIndex(
    label: string,
    property: string,
    dimensions: number,
    options?: VectorIndexOptions
  ): Promise<void> {
    this.ensureOpen();
    this.ffi!.createNodeVectorIndex(this.dbHandle!, label, property, dimensions, options);
  }

  /**
   * Remove a declared scoped vector index and reclaim its pages.
   */
  async dropNodeVectorIndex(label: string, property: string): Promise<void> {
    this.ensureOpen();
    this.ffi!.dropNodeVectorIndex(this.dbHandle!, label, property);
  }

  /**
   * Whether a scoped vector index is declared for `label` and `property`.
   */
  async hasNodeVectorIndex(label: string, property: string): Promise<boolean> {
    this.ensureOpen();
    return this.ffi!.hasNodeVectorIndex(this.dbHandle!, label, property);
  }

  /**
   * Full-text search.
   *
   * @param label - Node label whose index to search
   * @param property - Property whose index to search
   * @param query - Search query
   * @param options - Search options
   * @returns Matching nodes with scores
   * @throws If no index is declared for this label and property. That is
   *   deliberately not an empty result: a mistyped property name and a query
   *   that found nothing are different situations.
   */
  async ftsSearch(
    label: string,
    property: string,
    query: string,
    options?: FtsSearchOptions
  ): Promise<Array<{ nodeId: bigint; score: number }>> {
    this.ensureOpen();
    const ffi = this.ffi!;
    const limit = options?.limit ?? 10;
    const hasFilter = options?.filterProperty !== undefined;
    if (!hasFilter && options?.filterValue !== undefined) {
      throw new TypeError('filterProperty is required when filterValue is provided');
    }

    const resultHandle = hasFilter
      ? ffi.ftsSearchFiltered(
          this.dbHandle!,
          label,
          property,
          query,
          limit,
          options!.filterProperty!,
          options!.filterValue ?? null
        )
      : ffi.ftsSearch(this.dbHandle!, label, property, query, limit);
    try {
      const count = ffi.ftsResultCount(resultHandle);
      const results: Array<{ nodeId: bigint; score: number }> = [];
      for (let i = 0; i < count; i++) {
        results.push(ffi.ftsResultGet(resultHandle, i));
      }
      return results;
    } finally {
      ffi.ftsResultFree(resultHandle);
    }
  }

  /**
   * Pre-filtered BM25 full-text search.
   */
  async ftsSearchFiltered(
    label: string,
    property: string,
    query: string,
    filterProperty: string,
    filterValue: PropertyValue,
    options?: Omit<FtsSearchOptions, 'filterProperty' | 'filterValue'>
  ): Promise<Array<{ nodeId: bigint; score: number }>> {
    return this.ftsSearch(label, property, query, {
      ...options,
      filterProperty,
      filterValue,
    });
  }

  /**
   * Declare a full-text index over one label/property pair.
   *
   * The property holds the text. Declaring reads it from every node already
   * carrying the label, and writes maintain it from then on. Only string
   * properties are indexed.
   */
  async createNodeFtsIndex(
    label: string,
    property: string,
    options?: FtsIndexOptions
  ): Promise<void> {
    this.ensureOpen();
    this.ffi!.createNodeFtsIndex(this.dbHandle!, label, property, options);
  }

  /**
   * Remove a declared full-text index and everything it stored.
   */
  async dropNodeFtsIndex(label: string, property: string): Promise<void> {
    this.ensureOpen();
    this.ffi!.dropNodeFtsIndex(this.dbHandle!, label, property);
  }

  /**
   * Whether a full-text index is declared for this label and property.
   */
  async hasNodeFtsIndex(label: string, property: string): Promise<boolean> {
    this.ensureOpen();
    return this.ffi!.hasNodeFtsIndex(this.dbHandle!, label, property);
  }

  /**
   * Declare a full-text index over one relationship type/property pair.
   *
   * A Cypher `-[x:TYPE]->` pattern with `x.property @@ "query"` searches it.
   */
  async createEdgeFtsIndex(
    edgeType: string,
    property: string,
    options?: FtsIndexOptions
  ): Promise<void> {
    this.ensureOpen();
    this.ffi!.createEdgeFtsIndex(this.dbHandle!, edgeType, property, options);
  }

  /**
   * Remove a declared relationship full-text index.
   */
  async dropEdgeFtsIndex(edgeType: string, property: string): Promise<void> {
    this.ensureOpen();
    this.ffi!.dropEdgeFtsIndex(this.dbHandle!, edgeType, property);
  }

  /**
   * Whether an index is declared for this relationship type and property.
   */
  async hasEdgeFtsIndex(edgeType: string, property: string): Promise<boolean> {
    this.ensureOpen();
    return this.ffi!.hasEdgeFtsIndex(this.dbHandle!, edgeType, property);
  }

  /**
   * Fuzzy full-text search with typo tolerance.
   *
   * @param label - Node label whose index to search
   * @param property - Property whose index to search
   * @param query - Search query
   * @param options - Search options including maxDistance and minTermLength
   * @returns Matching nodes with scores
   */
  async ftsSearchFuzzy(
    label: string,
    property: string,
    query: string,
    options?: FtsSearchOptions & { maxDistance?: number; minTermLength?: number }
  ): Promise<Array<{ nodeId: bigint; score: number }>> {
    this.ensureOpen();
    const ffi = this.ffi!;
    const limit = options?.limit ?? 10;
    const maxDistance = options?.maxDistance ?? 0;
    const minTermLength = options?.minTermLength ?? 0;

    const resultHandle = ffi.ftsSearchFuzzy(this.dbHandle!, label, property, query, limit, maxDistance, minTermLength);
    try {
      const count = ffi.ftsResultCount(resultHandle);
      const results: Array<{ nodeId: bigint; score: number }> = [];
      for (let i = 0; i < count; i++) {
        results.push(ffi.ftsResultGet(resultHandle, i));
      }
      return results;
    } finally {
      ffi.ftsResultFree(resultHandle);
    }
  }

  /**
   * Fold the log (the -wal file) into the database file now.
   *
   * A commit is durable once it is in the log; a checkpoint writes the pages
   * the log's commits changed into the database file and can then empty the
   * log. `'passive'` writes the changed pages unless one is in use, in which
   * case it writes nothing and reports 0 pages, and leaves the log in place.
   * `'full'` writes every changed page and leaves the log in place.
   * `'truncate'` (the default, and what automatic checkpoints do) does what
   * `'full'` does and then empties the log; it is the only mode that bounds the
   * log's size.
   *
   * @param mode - `'passive'`, `'full'` or `'truncate'`; anything else throws a
   *   TypeError before the library is called
   * @returns What the checkpoint did
   * @throws LatticeError with code -9 (`ReadOnly`) on a read-only database,
   *   -8 (`LockTimeout`) if a transaction already has records in the log, -2
   *   (`IoError`) if writing failed (the log still holds every commit), and -14
   *   (`Unsupported`) if the native library has no `lattice_checkpoint`
   */
  async checkpoint(mode: CheckpointMode = 'truncate'): Promise<CheckpointStats> {
    this.ensureOpen();
    return this.ffi!.checkpoint(this.dbHandle!, mode);
  }

  /**
   * Set when commits checkpoint from now on.
   *
   * A commit runs a `'truncate'` checkpoint once the log holds `maxWalFrames`
   * frames (one frame is one page, usually 4096 bytes), and no sooner than
   * `minIntervalMs` after the last automatic one. `maxWalFrames = 0` switches
   * automatic checkpoints off: the log grows until {@link Database.checkpoint}
   * runs, though closing still folds it into the file. Without this call the
   * LATTICE_AUTO_CHECKPOINT_FRAMES environment variable sets the frame count
   * (0 for none), and without that the log may grow to an eighth of the page
   * cache, from 1000 frames up to 64 MB. This call wins over the variable, and
   * its count is used as given, not scaled to the cache. It has no effect on
   * a read-only database.
   *
   * A larger interval means fewer checkpoints, each a longer pause for the
   * commit that runs it, a longer log on disk and more to replay after a crash.
   * A smaller one means shorter pauses, more often.
   *
   * @throws RangeError if either argument is not a non-negative safe integer;
   *   LatticeError with code -14 (`Unsupported`) if the native library has no
   *   `lattice_set_auto_checkpoint`
   */
  async setAutoCheckpoint(maxWalFrames: number, minIntervalMs = 0): Promise<void> {
    this.ensureOpen();
    this.ffi!.setAutoCheckpoint(this.dbHandle!, maxWalFrames, minIntervalMs);
  }

  /**
   * Create an online hot backup of this database at `destPath` without closing
   * it or blocking concurrent readers.
   *
   * Executes asynchronously on a Koffi worker thread so Node's event loop and
   * concurrent read-only queries continue running while the backup streams to
   * `<destPath>.partial`, syncs, and atomically renames into `destPath`.
   */
  async backup(destPath: string): Promise<BackupStats> {
    this.ensureOpen();
    if (typeof destPath !== 'string') {
      throw new TypeError('destPath must be a string');
    }
    if (destPath.length === 0) {
      throw new LatticeError('destPath must not be empty', LatticeErrorCode.InvalidArg);
    }
    return this.ffi!.backupAsync(this.dbHandle!, destPath);
  }

  /**
   * Create an instant Copy-on-Write writable in-memory fork of this database.
   *
   * Works across `:memory:`, deserialized, read-only, and file-backed databases
   * (as well as forks of forks). Unmodified 4 KB pages are shared via atomic
   * reference counting or faulted lazily from disk; mutations on either side copy
   * only the modified pages and never affect the other handle or disk.
   */
  async fork(): Promise<Database> {
    this.ensureOpen();
    const forkHandle = this.ffi!.fork(this.dbHandle!);
    const forked = Object.create(Database.prototype) as Database;
    const maybeBorrowed = (this as unknown as { borrowed?: Uint8Array | null }).borrowed ?? null;
    Object.assign(forked, {
      path: ':memory:',
      options: { ...this.options, create: false, readOnly: false },
      ffi: this.ffi,
      dbHandle: forkHandle,
      closed: false,
      borrowed: maybeBorrowed,
    });
    return forked;
  }

  /**
   * Compute a structured delta of this database relative to `base`.
   */
  async diff(base: Database): Promise<GraphDiff> {
    this.ensureOpen();
    if (!(base instanceof Database)) {
      throw new TypeError('base must be a Database');
    }
    base.ensureOpen();
    return this.ffi!.diff(this.dbHandle!, base.dbHandle!);
  }

  /**
   * Atomically merge committed mutations from `fork` into this database.
   */
  async mergeFork(fork: Database): Promise<MergeStats> {
    this.ensureOpen();
    if (!(fork instanceof Database)) {
      throw new TypeError('fork must be a Database');
    }
    fork.ensureOpen();
    return this.ffi!.mergeFork(this.dbHandle!, fork.dbHandle!);
  }

  /**
   * Return a structured observability snapshot (storage, buffer pool, WAL,
   * transactions, query cache, microsecond latency histograms, stream lag,
   * and slow-query flight recorder).
   */
  async metrics(): Promise<DatabaseMetrics> {
    this.ensureOpen();
    return this.ffi!.metrics(this.dbHandle!);
  }

  /**
   * Export engine telemetry in Prometheus / OpenMetrics text exposition format.
   */
  async metricsPrometheus(): Promise<string> {
    this.ensureOpen();
    return this.ffi!.metricsPrometheus(this.dbHandle!);
  }

  /**
   * Reset cumulative counters, latency histograms, and recorded slow queries.
   */
  async resetMetrics(): Promise<void> {
    this.ensureOpen();
    this.ffi!.resetMetrics(this.dbHandle!);
  }

  /**
   * Configure the slow-query flight recorder threshold in microseconds (0 captures all).
   */
  async setSlowQueryThresholdUs(thresholdUs: number | bigint): Promise<void> {
    this.ensureOpen();
    this.ffi!.setSlowQueryThresholdUs(this.dbHandle!, thresholdUs);
  }

  /**
   * Clear all entries currently held in the slow-query flight recorder.
   */
  async clearSlowQueries(): Promise<void> {
    this.ensureOpen();
    this.ffi!.clearSlowQueries(this.dbHandle!);
  }

  /**
   * Create and initialize a declarative {@link AutoEmbedder} pipeline over this database.
   */
  async autoEmbed(options: AutoEmbedderOptions): Promise<AutoEmbedder> {
    this.ensureOpen();
    const { AutoEmbedder: AutoEmbedderClass } = await import('./auto_embed');
    const pipeline = new AutoEmbedderClass(this, options);
    await pipeline.ensureIndex();
    return pipeline;
  }

  /**
   * Run Forward-Push Local Personalized PageRank over the live graph.
   */
  async personalizedPageRank(
    seeds: Array<bigint | PprSeed>,
    options: PprOptions = {}
  ): Promise<PprNode[]> {
    this.ensureOpen();
    return this.ffi!.personalizedPageRank(this.dbHandle!, false, seeds, options);
  }

  /**
   * Retrieve token-budgeted GraphRAG context fusing BM25, HNSW vector search, and Local PPR.
   */
  async retrieveContext(options: ContextOptions = {}): Promise<ContextResult> {
    this.ensureOpen();
    return this.ffi!.retrieveContext(this.dbHandle!, false, options);
  }

  /**
   * Incrementally index a directory, codebase, or Markdown vault into the graph.
   */
  async indexDirectory(dirPath: string, options: IndexOptions = {}): Promise<IndexStats> {
    this.ensureOpen();
    return this.ffi!.indexDirectory(this.dbHandle!, dirPath, options);
  }

  /**
   * Materialize or incrementally refresh the multi-level Leiden `:Community` hierarchy.
   */
  async refreshHierarchy(options: HierarchyOptions = {}): Promise<HierarchyStats> {
    this.ensureOpen();
    return this.ffi!.refreshHierarchy(this.dbHandle!, options);
  }

  /**
   * Attach a custom thematic summary to a `:Community` node.
   */
  async setCommunitySummary(communityNodeId: bigint, summary: string): Promise<void> {
    this.ensureOpen();
    this.ffi!.setCommunitySummary(this.dbHandle!, communityNodeId, summary);
  }

  /**
   * Export a compact `LSM1` block-hash manifest for this database.
   */
  async snapshotManifest(): Promise<Uint8Array> {
    this.ensureOpen();
    return this.ffi!.snapshotManifest(this.dbHandle!);
  }

  /**
   * Export a binary `LSD1` page delta relative to `baseManifest` (or bootstrap when omitted/null).
   */
  async snapshotDiff(baseManifest?: Uint8Array | null): Promise<Uint8Array> {
    this.ensureOpen();
    return this.ffi!.snapshotDiff(this.dbHandle!, baseManifest);
  }

  /**
   * Build an `LSM1` manifest directly from raw `.ltdb` or `LENC` database bytes.
   */
  static snapshotManifestBytes(dbBytes: Uint8Array): Uint8Array {
    return getFFI().snapshotManifestBytes(dbBytes);
  }

  /**
   * Compute an `LSD1` delta for `targetBytes` relative to `baseManifest`.
   */
  static snapshotDiffBytes(targetBytes: Uint8Array, baseManifest?: Uint8Array | null): Uint8Array {
    return getFFI().snapshotDiffBytes(targetBytes, baseManifest);
  }

  /**
   * Apply an `LSD1` delta onto `baseBytes` (or `null` / omitted for a bootstrap delta).
   */
  static snapshotApplyBytes(deltaBytes: Uint8Array, baseBytes?: Uint8Array | null): Uint8Array {
    return getFFI().snapshotApplyBytes(deltaBytes, baseBytes);
  }

  /**
   * Inspect header and block statistics of an `LSD1` snapshot delta.
   */
  static snapshotInspectDelta(deltaBytes: Uint8Array): SnapshotDeltaInfo {
    return getFFI().snapshotInspectDelta(deltaBytes);
  }

  /**
   * Clear the query cache.
   *
   * Removes all cached parsed queries, forcing re-parsing on next execution.
   */
  async cacheClear(): Promise<void> {
    this.ensureOpen();
    this.ffi!.cacheClear(this.dbHandle!);
  }

  /**
   * Stream a byte sub-range of `span` without loading untouched chunks.
   */
  async readSpan(
    span: import('./types').Span,
    options: import('./types').ReadSpanOptions = {}
  ): Promise<Uint8Array> {
    this.ensureOpen();
    return this.ffi!.spanRead(
      this.dbHandle!,
      null,
      span,
      options.offset ?? 0,
      options.maxLength
    );
  }

  /**
   * Stream a UTF-8 sub-range of `span` without loading untouched chunks.
   */
  async readSpanText(
    span: import('./types').Span,
    options: import('./types').ReadSpanOptions = {}
  ): Promise<string> {
    const bytes = await this.readSpan(span, options);
    return new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  }

  /**
   * Repack fragmented (<50% live) packed small-blob chunks without rewriting graph records.
   */
  async blobsGc(): Promise<import('./types').BlobsGcStats> {
    this.ensureOpen();
    return this.ffi!.blobsGc(this.dbHandle!);
  }

  /**
   * Run unified multi-field `BM25F`, hybrid RRF, and graph-aware search via `CALL db.search`.
   */
  async search(queryText: string, options: SearchOptions = {}): Promise<SearchHit[]> {
    this.ensureOpen();
    const optsMap: Record<string, PropertyValue> = {
      limit: options.limit ?? 10,
    };
    if (options.label !== undefined) optsMap.label = options.label;
    if (options.fields !== undefined) {
      optsMap.fields = Array.isArray(options.fields)
        ? [...options.fields]
        : { ...options.fields };
    }
    if (options.autoFieldWeights !== undefined) optsMap.autoFieldWeights = options.autoFieldWeights;
    if (options.enableLexical !== undefined) optsMap.enableLexical = options.enableLexical;
    if (options.enableBm25f !== undefined) optsMap.enableBm25f = options.enableBm25f;
    if (options.proximityBoost !== undefined) optsMap.proximityBoost = options.proximityBoost;
    if (options.proximityWindow !== undefined) optsMap.proximityWindow = options.proximityWindow;
    if (options.minShouldMatch !== undefined) optsMap.minShouldMatch = options.minShouldMatch;
    if (options.quorumMinTerms !== undefined) optsMap.quorumMinTerms = options.quorumMinTerms;
    if (options.fuzzyFallback !== undefined) optsMap.fuzzyFallback = options.fuzzyFallback;
    if (options.prefixLastToken !== undefined) optsMap.prefixLastToken = options.prefixLastToken;
    if (options.enableVector !== undefined) optsMap.enableVector = options.enableVector;
    if (options.vectorProperty !== undefined) optsMap.vectorProperty = options.vectorProperty;
    if (options.queryVector !== undefined) {
      optsMap.queryVector = Array.from(options.queryVector);
    }
    if (options.useLocalEmbed !== undefined) optsMap.useLocalEmbed = options.useLocalEmbed;
    if (options.embedModel !== undefined) optsMap.embedModel = options.embedModel;
    if (options.useHashEmbed !== undefined) optsMap.useHashEmbed = options.useHashEmbed;
    if (options.rrfK !== undefined) optsMap.rrfK = options.rrfK;
    if (options.lexicalWeight !== undefined) optsMap.lexicalWeight = options.lexicalWeight;
    if (options.vectorWeight !== undefined) optsMap.vectorWeight = options.vectorWeight;
    if (options.scoreCalibrationWeight !== undefined) {
      optsMap.scoreCalibrationWeight = options.scoreCalibrationWeight;
    }
    if (options.useLocalRerank !== undefined) optsMap.useLocalRerank = options.useLocalRerank;
    if (options.rerankModel !== undefined) optsMap.rerankModel = options.rerankModel;
    if (options.rerankProperty !== undefined) optsMap.rerankProperty = options.rerankProperty;
    if (options.authorityWeight !== undefined) optsMap.authorityWeight = options.authorityWeight;
    if (options.authorityEdge !== undefined) optsMap.authorityEdge = options.authorityEdge;
    if (options.parentEdge !== undefined) optsMap.parentEdge = options.parentEdge;
    if (options.parentIncoming !== undefined) optsMap.parentIncoming = options.parentIncoming;
    if (options.maxPerParent !== undefined) optsMap.maxPerParent = options.maxPerParent;
    if (options.mmrLambda !== undefined) optsMap.mmrLambda = options.mmrLambda;
    if (options.filterProperty !== undefined) {
      optsMap.filterProperty = options.filterProperty;
      if (options.filterValue !== undefined) optsMap.filterValue = options.filterValue;
      if (options.filterMin !== undefined) optsMap.filterMin = options.filterMin;
      if (options.filterMax !== undefined) optsMap.filterMax = options.filterMax;
      if (options.filterMinInclusive !== undefined) {
        optsMap.filterMinInclusive = options.filterMinInclusive;
      }
      if (options.filterMaxInclusive !== undefined) {
        optsMap.filterMaxInclusive = options.filterMaxInclusive;
      }
      if (options.filterIn !== undefined) optsMap.filterIn = [...options.filterIn];
    }
    if (options.highlightProperty !== undefined) {
      optsMap.highlightProperty = options.highlightProperty;
    }

    const cypher =
      'CALL db.search($q, $opts) ' +
      'YIELD rank, nodeId, score, lexicalScore, vectorDistance, snippet ' +
      'RETURN rank, nodeId, score, lexicalScore, vectorDistance, snippet';
    const res = await this.query(cypher, { q: queryText, opts: optsMap });
    return res.rows.map((row) => ({
      rank: Number(row.rank),
      nodeId: typeof row.nodeId === 'bigint' ? row.nodeId : BigInt(Number(row.nodeId)),
      score: Number(row.score),
      lexicalScore: Number(row.lexicalScore),
      vectorDistance:
        typeof row.vectorDistance === 'number' || typeof row.vectorDistance === 'bigint'
          ? Number(row.vectorDistance)
          : null,
      snippet: typeof row.snippet === 'string' ? row.snippet : null,
    }));
  }

  /**
   * Get query cache statistics.
   *
   * @returns Object with entries count, hit count, and miss count.
   */
  async cacheStats(): Promise<{ entries: number; hits: number; misses: number }> {
    this.ensureOpen();
    return this.ffi!.cacheStats(this.dbHandle!);
  }

  /**
   * Get the database file path.
   */
  getPath(): string {
    return this.path;
  }

  /**
   * Check if the database is open.
   */
  isOpen(): boolean {
    return this.dbHandle !== null && !this.closed;
  }

  /**
   * Ensure the database is open.
   */
  private ensureOpen(): void {
    if (this.dbHandle === null || this.closed) {
      throw new Error('Database is not open');
    }
  }
}

/**
 * Open a database from bytes produced by {@link Database.serialize}.
 *
 * Pair this with your own object storage client to keep many small databases in
 * a bucket:
 *
 * ```typescript
 * const blob = await s3.send(new GetObjectCommand({ Bucket, Key }));
 * const db = deserialize(await blob.Body.transformToByteArray());
 * db.query("CREATE (n:Note {text: 'hello'})");
 * await s3.send(new PutObjectCommand({ Bucket, Key, Body: db.serialize(), IfMatch: etag }));
 * ```
 *
 * The options mean what they mean to {@link Database}, apart from `create` and
 * `readOnly`, which are ignored. Bytes that hold a vector index open with the
 * configuration they record, and any vector option that is set must match it
 * (code -18, `ConfigMismatch`, otherwise); `enableVectors` creates an index,
 * configured by the vector options, in bytes that have none. `syncMode`,
 * `fullFsync`, `vectorMetric`, `vectorM`, `vectorEfConstruction` and
 * `changefeedRetention` (which sets the policy as an open does) need a
 * native library with `lattice_deserialize_v5`; against an older one, setting
 * any of them throws with code -14 (`Unsupported`).
 *
 * The bytes are copied, so the caller may discard them as soon as this returns.
 * Changes made afterwards do not travel back to them.
 *
 * Pass `copy = false` to point at `bytes` instead of duplicating them, which
 * halves what a freshly loaded database costs in memory. Each page becomes a
 * copy of its own the first time it is written, so reading a database and
 * changing a little of it keeps one copy of nearly all of it, and `bytes` itself
 * is never modified. The returned database holds a reference to `bytes` for as
 * long as it is open, so there is nothing to keep alive by hand — but do not
 * detach its underlying ArrayBuffer, for instance by transferring it to a
 * worker, while the database is open.
 *
 * Passing `IfMatch` above is worth the trouble. Two workers that read the same
 * object, change it, and write it back will otherwise silently overwrite each
 * other, and nothing reports an error when they do.
 */
export function deserialize(
  bytes: Uint8Array,
  options: DatabaseOptions = {},
  copy = true
): Database {
  const ffi = getFFI();
  const handle = ffi.deserialize(bytes, {
    cacheSizeMb: options.cacheSizeMb,
    enableWal: options.enableWal,
    enableAdjacencyCache: options.enableAdjacencyCache,
    enableVectors: options.enableVectors,
    enableVector: options.enableVector,
    vectorDimensions: options.vectorDimensions,
    lock: options.lock,
    syncMode: options.syncMode,
    fullFsync: options.fullFsync,
    vectorMetric: options.vectorMetric,
    vectorM: options.vectorM,
    vectorEfConstruction: options.vectorEfConstruction,
    changefeedRetention: options.changefeedRetention,
  }, copy);

  // The handle is already open, so the wrapper is attached to it rather than
  // being asked to open a path of its own.
  const db = Object.create(Database.prototype) as Database;
  Object.assign(db, {
    path: '<deserialized>',
    options: { ...options },
    ffi,
    dbHandle: handle,
    closed: false,
    // Borrowed bytes have to outlive the database. Holding the reference here is
    // what makes that true without asking the caller to think about it.
    borrowed: copy ? null : bytes,
  });
  return db;
}

/**
 * Build an `LSM1` manifest directly from raw `.ltdb` or `LENC` database bytes.
 */
export function snapshotManifestBytes(dbBytes: Uint8Array): Uint8Array {
  return Database.snapshotManifestBytes(dbBytes);
}

/**
 * Compute an `LSD1` delta for `targetBytes` relative to `baseManifest`.
 */
export function snapshotDiffBytes(
  targetBytes: Uint8Array,
  baseManifest?: Uint8Array | null
): Uint8Array {
  return Database.snapshotDiffBytes(targetBytes, baseManifest);
}

/**
 * Apply an `LSD1` delta onto `baseBytes` (or `null` / omitted for a bootstrap delta).
 */
export function snapshotApplyBytes(
  deltaBytes: Uint8Array,
  baseBytes?: Uint8Array | null
): Uint8Array {
  return Database.snapshotApplyBytes(deltaBytes, baseBytes);
}

/**
 * Inspect header and block statistics of an `LSD1` snapshot delta.
 */
export function snapshotInspectDelta(deltaBytes: Uint8Array): SnapshotDeltaInfo {
  return Database.snapshotInspectDelta(deltaBytes);
}
