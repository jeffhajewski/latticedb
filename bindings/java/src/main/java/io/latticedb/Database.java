package io.latticedb;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Objects;

/**
 * An open LatticeDB database.
 *
 * <p>Instances own a native database handle; always close them (try-with-resources):
 * <pre>{@code
 * try (Database db = Database.open("knowledge.db", OpenOptions.defaults().create(true))) {
 *     try (Transaction txn = db.beginWrite()) {
 *         Node n = txn.createNode(List.of("Person"), Map.of("name", "Alice"));
 *         txn.commit();
 *     }
 * }
 * }</pre>
 */
public final class Database implements AutoCloseable {
    private final String path;
    private final OpenOptions options;
    private long handle;

    private Database(String path, OpenOptions options, long handle) {
        this.path = path;
        this.options = options;
        this.handle = handle;
    }

    /** The engine version string. */
    public static String version() {
        return Native.version();
    }

    /** Opens (or creates) a database file with default options. */
    public static Database open(String path) {
        return open(path, OpenOptions.defaults());
    }

    /** Opens (or creates) a database file at {@code path} with default options. */
    public static Database open(Path path) {
        Objects.requireNonNull(path, "path");
        return open(path.toString(), OpenOptions.defaults());
    }

    /** Opens (or creates) a database file at {@code path}. */
    public static Database open(Path path, OpenOptions options) {
        Objects.requireNonNull(path, "path");
        return open(path.toString(), options);
    }

    public static Database open(String path, OpenOptions options) {
        Objects.requireNonNull(options, "options");
        String encKey = options.encryptionKey();
        if (encKey == null && path != null && !":memory:".equals(path)) {
            String envKey = System.getenv("LATTICE_ENCRYPTION_KEY");
            if (envKey != null && !envKey.isEmpty()) {
                encKey = envKey;
            }
        }
        long handle;
        if (encKey != null) {
            handle = Native.openEncrypted(path, encKey, options.create(), options.readOnly(),
                    options.cacheSizeMB(), options.pageSize(), options.enableVectors(),
                    options.vectorDimensions(), options.enableWal(),
                    options.enableAdjacencyCache(), options.lock(),
                    options.syncModeCode(), options.fullFsyncCode(),
                    options.vectorMetricCode(), options.vectorM(),
                    options.vectorEfConstruction(), options.changefeedRetentionMode(),
                    options.changefeedRetentionValue());
        } else {
            handle = Native.open(path, options.create(), options.readOnly(),
                    options.cacheSizeMB(), options.pageSize(), options.enableVectors(),
                    options.vectorDimensions(), options.enableWal(),
                    options.enableAdjacencyCache(), options.lock(),
                    options.syncModeCode(), options.fullFsyncCode(),
                    options.vectorMetricCode(), options.vectorM(),
                    options.vectorEfConstruction(), options.changefeedRetentionMode(),
                    options.changefeedRetentionValue());
        }
        return new Database(path, options, handle);
    }

    /** Opens an in-memory database from bytes produced by {@link #serialize()}. */
    public static Database deserialize(byte[] bytes) {
        return deserialize(bytes, OpenOptions.defaults());
    }

    /**
     * Opens an in-memory database from bytes produced by {@link #serialize()}.
     * The bytes are copied, so the caller may reuse or discard them after this
     * method returns. Changes do not affect the input array.
     *
     * <p>The options mean what they mean to {@link #open(String, OpenOptions)},
     * apart from {@code create} and {@code readOnly}, which are ignored. Bytes
     * that hold a vector index open with the configuration they record, and
     * any vector option that is set must match it, or this throws
     * {@link ErrorCode#CONFIG_MISMATCH}; {@code enableVectors(true)} creates
     * an index, configured by the vector options, in bytes that have none.</p>
     */
    public static Database deserialize(byte[] bytes, OpenOptions options) {
        Objects.requireNonNull(bytes, "bytes");
        Objects.requireNonNull(options, "options");
        long handle = Native.deserialize(bytes, options.cacheSizeMB(), options.pageSize(),
                options.enableVectors(), options.vectorDimensions(), options.enableWal(),
                options.enableAdjacencyCache(), options.lock(),
                options.syncModeCode(), options.fullFsyncCode(),
                options.vectorMetricCode(), options.vectorM(),
                options.vectorEfConstruction(), options.changefeedRetentionMode(),
                options.changefeedRetentionValue());
        return new Database("<deserialized>", options, handle);
    }

    public String getPath() {
        return path;
    }

    public boolean isOpen() {
        return handle != 0;
    }

    /**
     * Closes the database. Throws {@link ErrorCode#INVALID_ARG} while a
     * transaction or result from it is still open; the database then stays
     * open, so end those and close again. An {@link ErrorCode#IO} failure
     * still closes it.
     */
    @Override
    public synchronized void close() {
        if (handle == 0) {
            return;
        }
        try {
            Native.close(handle);
        } catch (LatticeException e) {
            // Only a refused close leaves the native database open. Keeping
            // the handle lets the caller finish what is open and try again;
            // dropping it would strand the file lock and the unflushed log.
            if (e.getErrorCode() == ErrorCode.IO) {
                handle = 0;
            }
            throw e;
        }
        handle = 0;
    }

    // Synchronized against close(): without this, one thread can read a
    // live handle while another closes and frees it, leaving the first
    // with a stale jlong. The C API hands out tokens that are never reused,
    // so a freed handle is refused with err_invalid_arg, but the caller
    // still gets an error from an operation that raced a close.
    synchronized long handle() {
        long h = handle;
        if (h == 0) {
            throw new LatticeException(ErrorCode.ERROR, "database is not open");
        }
        return h;
    }

    /**
     * Returns the complete database file as bytes, including pending WAL data.
     * Serialization fails with {@link ErrorCode#LOCK_TIMEOUT} while a
     * transaction is open.
     */
    public byte[] serialize() {
        return Native.serialize(handle());
    }

    /* ------------------------------------------------------------------ */
    /* Transactions                                                        */
    /* ------------------------------------------------------------------ */

    /** Begins a read-only transaction. */
    public Transaction beginRead() {
        return new Transaction(this, true);
    }

    /** Begins a read-write transaction. At most one writer may be active. */
    public Transaction beginWrite() {
        if (options.readOnly()) {
            throw new LatticeException(ErrorCode.READ_ONLY,
                    "cannot write to a read-only database");
        }
        return new Transaction(this, false);
    }

    /** Runs {@code body} in an auto-managed read-only transaction (mirrors
     * the Go binding's View). */
    public <T> T read(java.util.function.Function<Transaction, T> body) {
        try (Transaction txn = beginRead()) {
            return body.apply(txn);
        }
    }

    /**
     * Runs {@code body} in a write transaction, committing on success and
     * rolling back on exception (mirrors the Go binding's Update).
     */
    public <T> T write(java.util.function.Function<Transaction, T> body) {
        try (Transaction txn = beginWrite()) {
            T result = body.apply(txn);
            txn.commit();
            return result;
        }
    }

    /* ------------------------------------------------------------------ */
    /* Query                                                               */
    /* ------------------------------------------------------------------ */

    /**
     * Executes a Cypher query with auto-managed transaction mode: read-only
     * queries execute concurrently under a shared read lock, while mutating
     * queries execute atomically in a write transaction.
     */
    public QueryResult query(String cypher, Map<String, Object> parameters) {
        if (!isOpen()) {
            throw new LatticeException(ErrorCode.ERROR, "database is not open");
        }
        if (cypher == null) {
            throw new LatticeException(ErrorCode.INVALID_ARG, "cypher must not be null");
        }
        String[] names = null;
        Object[] values = null;
        if (parameters != null && !parameters.isEmpty()) {
            int size = parameters.size();
            names = new String[size];
            values = new Object[size];
            int i = 0;
            for (Map.Entry<String, Object> entry : parameters.entrySet()) {
                names[i] = entry.getKey();
                values[i] = entry.getValue();
                i++;
            }
        }
        byte[] packed = Native.databaseQueryPacked(handle(), cypher, names, values);
        return PackedResultDecoder.decode(packed);
    }

    public QueryResult query(String cypher) {
        return query(cypher, Map.of());
    }

    /* ------------------------------------------------------------------ */
    /* Search                                                              */
    /* ------------------------------------------------------------------ */

    /**
     * The nearest nodes to {@code vector}. Throws {@link ErrorCode#UNSUPPORTED}
     * when the database was created without a vector index.
     */
    public List<VectorSearchResult> vectorSearch(float[] vector, VectorSearchOptions opts) {
        int k = opts == null ? 10 : opts.k();
        int ef = opts == null ? 0 : opts.efSearch();
        long db = handle();
        Object[] out = LatticeException.needingVectorIndex(
                "search vectors", () -> Native.vectorSearch(db, vector, k, ef));
        return zipVectorResults(out);
    }

    /** Declares a scoped HNSW + SQ8/f32 vector index over {@code (label, property)}. */
    public void createNodeVectorIndex(String label, String property, int dimensions,
                                      VectorIndexOptions opts) {
        int metric = (opts == null || opts.metric() == null) ? 0 : opts.metric().code();
        int m = opts == null ? 0 : opts.m();
        int efConstruction = opts == null ? 0 : opts.efConstruction();
        Native.createNodeVectorIndex(handle(), label, property, dimensions,
                metric, m, efConstruction);
    }

    /** Declares a scoped vector index with default cosine metric and HNSW parameters. */
    public void createNodeVectorIndex(String label, String property, int dimensions) {
        createNodeVectorIndex(label, property, dimensions, null);
    }

    /** Removes a declared scoped vector index and reclaims its pages. */
    public void dropNodeVectorIndex(String label, String property) {
        Native.dropNodeVectorIndex(handle(), label, property);
    }

    /** Whether a scoped vector index is declared for {@code label} and {@code property}. */
    public boolean hasNodeVectorIndex(String label, String property) {
        return Native.hasNodeVectorIndex(handle(), label, property);
    }

    /** Searches one declared scoped {@code (label, property)} vector index. */
    public List<VectorSearchResult> vectorSearch(String label, String property,
                                                 float[] vector, VectorSearchOptions opts) {
        int k = opts == null ? 10 : opts.k();
        int ef = opts == null ? 0 : opts.efSearch();
        Object[] out = Native.vectorSearchIndex(handle(), label, property, vector, k, ef);
        return zipVectorResults(out);
    }

    /**
     * Pre-filtered HNSW vector similarity search pushing {@code filterProperty == filterValue}
     * directly into the index search so multi-tenant or scoped queries never suffer top-K
     * post-filter starvation. Pass {@code null} or {@code ""} for {@code label} and
     * {@code vectorProperty} to search the global vector index.
     */
    public List<VectorSearchResult> vectorSearchFiltered(
            String label, String vectorProperty, float[] queryVector,
            int k, int efSearch, String filterProperty, Object filterValue) {
        long db = handle();
        boolean globalVec = (vectorProperty == null || vectorProperty.isEmpty());
        Object[] out = globalVec
                ? LatticeException.needingVectorIndex("search vectors", () ->
                        Native.vectorSearchFiltered(db, label, vectorProperty, queryVector,
                                k, efSearch, filterProperty, filterValue))
                : Native.vectorSearchFiltered(db, label, vectorProperty, queryVector,
                        k, efSearch, filterProperty, filterValue);
        return zipVectorResults(out);
    }

    /**
     * Declares a full-text index over one label/property pair.
     *
     * <p>The property holds the text. Declaring reads it from every node already
     * carrying the label, and writes maintain it from then on. Only string
     * properties are indexed.
     */
    public void createNodeFtsIndex(String label, String property) {
        Native.createNodeFtsIndex(handle(), label, property);
    }

    /** Declares a full-text index over one label/property pair with explicit {@link FtsIndexOptions}. */
    public void createNodeFtsIndex(String label, String property, FtsIndexOptions options) {
        if (options == null) {
            Native.createNodeFtsIndex(handle(), label, property);
            return;
        }
        Native.createNodeFtsIndexWithOptions(
                handle(), label, property,
                options.stemming(), options.splitIdentifiers(),
                options.trigrams(), options.stopWords(), options.removeAccents());
    }

    /** Removes a declared full-text index and everything it stored. */
    public void dropNodeFtsIndex(String label, String property) {
        Native.dropNodeFtsIndex(handle(), label, property);
    }

    /** Whether a full-text index is declared for this label and property. */
    public boolean hasNodeFtsIndex(String label, String property) {
        return Native.hasNodeFtsIndex(handle(), label, property);
    }

    /**
     * Declares a full-text index over one relationship type/property pair.
     *
     * <p>A Cypher {@code -[x:TYPE]->} pattern with {@code x.property @@ "query"}
     * searches it.
     */
    public void createEdgeFtsIndex(String edgeType, String property) {
        Native.createEdgeFtsIndex(handle(), edgeType, property);
    }

    /** Declares a full-text index over one relationship type/property pair with explicit {@link FtsIndexOptions}. */
    public void createEdgeFtsIndex(String edgeType, String property, FtsIndexOptions options) {
        if (options == null) {
            Native.createEdgeFtsIndex(handle(), edgeType, property);
            return;
        }
        Native.createEdgeFtsIndexWithOptions(
                handle(), edgeType, property,
                options.stemming(), options.splitIdentifiers(),
                options.trigrams(), options.stopWords(), options.removeAccents());
    }

    /** Removes a declared relationship full-text index. */
    public void dropEdgeFtsIndex(String edgeType, String property) {
        Native.dropEdgeFtsIndex(handle(), edgeType, property);
    }

    /** Whether an index is declared for this relationship type and property. */
    public boolean hasEdgeFtsIndex(String edgeType, String property) {
        return Native.hasEdgeFtsIndex(handle(), edgeType, property);
    }

    /**
     * Searches one declared full-text index.
     *
     * <p>Throws {@link ErrorCode#UNSUPPORTED} when no index is declared for this
     * label and property, rather than returning an empty list: a mistyped
     * property name and a query that found nothing are different situations.
     */
    public List<FTSSearchResult> ftsSearch(String label, String property,
                                           String query, FTSSearchOptions opts) {
        int limit = opts == null ? 10 : opts.limit();
        Object[] out = Native.ftsSearch(handle(), label, property, query, limit);
        return zipFtsResults(out);
    }

    public List<FTSSearchResult> ftsSearchFuzzy(String label, String property,
                                                String query, FTSSearchOptions opts) {
        int limit = opts == null ? 10 : opts.limit();
        int maxDistance = opts == null ? 0 : opts.maxDistance();
        int minTermLength = opts == null ? 0 : opts.minTermLength();
        Object[] out = Native.ftsSearchFuzzy(handle(), label, property, query, limit,
                maxDistance, minTermLength);
        return zipFtsResults(out);
    }

    /**
     * Pre-filtered BM25 full-text search pushing {@code filterProperty == filterValue}
     * directly into posting-list Top-K evaluation.
     */
    public List<FTSSearchResult> ftsSearchFiltered(
            String label, String property, String query, int limit,
            String filterProperty, Object filterValue) {
        Object[] out = Native.ftsSearchFiltered(
                handle(), label, property, query, limit, filterProperty, filterValue);
        return zipFtsResults(out);
    }

    static List<VectorSearchResult> zipVectorResults(Object[] out) {
        long[] ids = (long[]) out[0];
        float[] dists = (float[]) out[1];
        List<VectorSearchResult> results = new ArrayList<>(ids.length);
        for (int i = 0; i < ids.length; i++) {
            results.add(new VectorSearchResult(ids[i], dists[i]));
        }
        return results;
    }

    static List<FTSSearchResult> zipFtsResults(Object[] out) {
        long[] ids = (long[]) out[0];
        float[] scores = (float[]) out[1];
        List<FTSSearchResult> results = new ArrayList<>(ids.length);
        for (int i = 0; i < ids.length; i++) {
            results.add(new FTSSearchResult(ids[i], scores[i]));
        }
        return results;
    }

    /* ------------------------------------------------------------------ */
    /* Schema / labels                                                     */
    /* ------------------------------------------------------------------ */

    /** Creates an explicit equality index for a node label/property pair. */
    public void createNodePropertyIndex(String label, String property) {
        Native.createNodePropertyIndex(handle(), label, property);
    }

    public void dropNodePropertyIndex(String label, String property) {
        Native.dropNodePropertyIndex(handle(), label, property);
    }

    /** Creates an explicit equality index for an edge type/property pair. */
    public void createEdgePropertyIndex(String edgeType, String property) {
        Native.createEdgePropertyIndex(handle(), edgeType, property);
    }

    public void dropEdgePropertyIndex(String edgeType, String property) {
        Native.dropEdgePropertyIndex(handle(), edgeType, property);
    }

    /**
     * Returns every node id carrying the given label. Unknown labels yield
     * an empty list.
     */
    public List<Long> getNodesByLabel(String label) {
        return toIdList(Native.getNodesByLabel(handle(), label));
    }

    static List<Long> toIdList(long[] ids) {
        List<Long> out = new ArrayList<>(ids.length);
        for (long id : ids) {
            out.add(id);
        }
        return out;
    }

    /* ------------------------------------------------------------------ */
    /* Streams                                                             */
    /* ------------------------------------------------------------------ */

    /**
     * Reads records after a sequence cursor without committing offsets. If no
     * records are available, waits up to {@code timeoutMs} for a same-process
     * commit wakeup.
     */
    public List<StreamRecord> readStream(String stream, long afterSequence,
                                         int limit, int timeoutMs) {
        Object[] out = Native.streamRead(handle(), stream, afterSequence, limit, timeoutMs);
        long[] seqs = (long[]) out[0];
        String[] kinds = (String[]) out[1];
        Object[] payloads = (Object[]) out[2];
        List<StreamRecord> records = new ArrayList<>(seqs.length);
        for (int i = 0; i < seqs.length; i++) {
            records.add(new StreamRecord(seqs[i], kinds[i], payloads[i]));
        }
        return records;
    }

    /** Consumer offset for a stream, empty when the consumer has none. */
    public OptionalLong getStreamOffset(String stream, String consumer) {
        Object[] out = Native.streamGetOffset(handle(), stream, consumer);
        boolean exists = (Boolean) out[1];
        if (!exists) {
            return OptionalLong.empty();
        }
        return OptionalLong.of((Long) out[0]);
    }

    /** Latest sequence published to a stream, or 0 when it has no records. */
    public long getLastSequence(String stream) {
        return Native.streamGetLastSequence(handle(), stream);
    }

    /**
     * Reads the built-in graph changefeed: up to {@code limit} records with a
     * sequence greater than {@code afterSequence}, oldest first.
     * {@code afterSequence} 0 reads from the oldest event held.
     *
     * @throws ChangesTrimmedException (a {@link ErrorCode#NOT_FOUND}) when
     *     retention or a trim has dropped the events after
     *     {@code afterSequence}: the reader has missed changes
     * @throws LatticeException with {@link ErrorCode#UNSUPPORTED} when the
     *     retention policy is {@code "off"}
     */
    public List<StreamRecord> changes(long afterSequence, int limit, int timeoutMs) {
        try {
            return readStream("__lattice_changes", afterSequence, limit, timeoutMs);
        } catch (LatticeException e) {
            if (e.getErrorCode() == ErrorCode.NOT_FOUND) {
                throw new ChangesTrimmedException(afterSequence);
            }
            if (e.getErrorCode() == ErrorCode.UNSUPPORTED) {
                throw new LatticeException(ErrorCode.UNSUPPORTED,
                        "the changefeed is off (changefeedRetention \"off\")");
            }
            throw e;
        }
    }

    /** The changefeed's retention policy and the events it holds. */
    public ChangefeedStatus changefeedStatus() {
        long[] out = Native.changefeedStatus(handle());
        return new ChangefeedStatus(
                OpenOptions.changefeedRetentionText((int) out[0], out[1]), out[2], out[3]);
    }

    /**
     * Applies the changefeed's retention policy in full now (checkpoints apply
     * it a bounded number of events at a time) and makes that durable.
     *
     * @return the number of events dropped
     * @throws LatticeException with {@link ErrorCode#LOCK_TIMEOUT} while a
     *     write transaction is open
     */
    public long trimChangefeed() {
        return Native.changefeedTrim(handle());
    }

    /* ------------------------------------------------------------------ */
    /* Query cache                                                         */
    /* ------------------------------------------------------------------ */

    public void cacheClear() {
        Native.cacheClear(handle());
    }

    public QueryCacheStats cacheStats() {
        Object[] out = Native.cacheStats(handle());
        return new QueryCacheStats((Integer) out[0], (Long) out[1], (Long) out[2]);
    }

    /* ------------------------------------------------------------------ */
    /* Checkpoints                                                         */
    /* ------------------------------------------------------------------ */

    /** Runs a {@link CheckpointMode#TRUNCATE} checkpoint now. */
    public CheckpointStats checkpoint() {
        return checkpoint(CheckpointMode.TRUNCATE);
    }

    /**
     * Folds the log (the {@code -wal} file) into the database file now.
     *
     * <p>A commit is durable once it is in the log; a checkpoint writes the
     * pages the log's commits changed into the database file and, with
     * {@link CheckpointMode#TRUNCATE}, empties the log.</p>
     *
     * <p>Throws {@link ErrorCode#READ_ONLY} on a read-only database,
     * {@link ErrorCode#LOCK_TIMEOUT} if a transaction already has records in
     * the log (a checkpoint would cut its commit off from them), and
     * {@link ErrorCode#IO} if writing failed, in which case the log still holds
     * every commit.</p>
     *
     * @throws NullPointerException if {@code mode} is null
     */
    public CheckpointStats checkpoint(CheckpointMode mode) {
        Objects.requireNonNull(mode, "mode");
        long[] out = Native.checkpoint(handle(), mode.code());
        return new CheckpointStats((int) out[0], out[1], out[2], out[3] != 0);
    }

    /**
     * Sets when commits checkpoint from now on.
     *
     * <p>A commit runs a {@link CheckpointMode#TRUNCATE} checkpoint once the
     * log holds {@code maxWalFrames} frames (one frame is one page, usually
     * 4096 bytes), and no sooner than {@code minIntervalMs} after the last
     * automatic one (0 for no minimum). {@code maxWalFrames} 0 switches
     * automatic checkpoints off: the log grows until {@link #checkpoint}
     * runs, though {@link #close()} still folds it into the file. Without this
     * call the {@code LATTICE_AUTO_CHECKPOINT_FRAMES} environment variable
     * sets the frame count (0 for none), and without that the log may grow to
     * an eighth of the page cache, from 1000 frames up to 64 MB. This call
     * wins over the variable, and its count is used as given, not scaled to
     * the cache. It has no effect on a
     * read-only database.</p>
     *
     * <p>A larger interval means fewer checkpoints, each a longer pause for
     * the commit that runs it, a longer log on disk and more to replay after a
     * crash. A smaller one means shorter pauses, more often.</p>
     *
     * @throws IllegalArgumentException if either argument is negative
     */
    public void setAutoCheckpoint(long maxWalFrames, long minIntervalMs) {
        if (maxWalFrames < 0) {
            throw new IllegalArgumentException(
                    "maxWalFrames must not be negative: " + maxWalFrames);
        }
        if (minIntervalMs < 0) {
            throw new IllegalArgumentException(
                    "minIntervalMs must not be negative: " + minIntervalMs);
        }
        Native.setAutoCheckpoint(handle(), maxWalFrames, minIntervalMs);
    }

    /**
     * Writes a consistent, standalone copy of the database (with no {@code -wal}
     * sidecar) to {@code destPath} while concurrent read queries and read-only
     * transactions continue executing without blocking.
     *
     * <p>Throws {@link ErrorCode#LOCK_TIMEOUT} if an active read-write
     * transaction is open, {@link ErrorCode#INVALID_ARG} if {@code destPath}
     * is empty or resolves to the live database path, and {@link ErrorCode#IO}
     * if writing the destination file failed.</p>
     */
    public BackupStats backup(String destPath) {
        if (destPath == null || destPath.isEmpty()) {
            throw new LatticeException(ErrorCode.INVALID_ARG,
                    "destPath must not be null or empty");
        }
        long[] out = Native.backup(handle(), destPath);
        return new BackupStats(out[0], (int) out[1], (int) out[2], out[3]);
    }

    /**
     * Writes a consistent, standalone copy of the database to {@code destPath}.
     *
     * @see #backup(String)
     */
    public BackupStats backup(Path destPath) {
        Objects.requireNonNull(destPath, "destPath");
        return backup(destPath.toString());
    }

    /**
     * Creates an instant Copy-on-Write writable in-memory fork of this database.
     *
     * <p>Works across {@code :memory:}, deserialized, read-only, and file-backed
     * databases (as well as forks of forks). Unmodified 4 KB pages are shared
     * via atomic reference counting or faulted lazily from disk; mutations on
     * either side copy only the modified pages and never affect the other handle
     * or disk.</p>
     */
    public Database fork() {
        long forkHandle = Native.fork(handle());
        return new Database(":memory:", OpenOptions.defaults(), forkHandle);
    }

    /**
     * Computes a structured JSON delta of this database relative to {@code base}.
     *
     * @throws NullPointerException if {@code base} is null
     */
    public String diffJson(Database base) {
        Objects.requireNonNull(base, "base");
        return Native.diffJson(handle(), base.handle());
    }

    /**
     * Atomically merges committed mutations from {@code fork} into this database
     * inside a single ACID write transaction.
     *
     * @throws NullPointerException if {@code fork} is null
     */
    public MergeStats mergeFork(Database fork) {
        Objects.requireNonNull(fork, "fork");
        long[] s = Native.mergeFork(handle(), fork.handle());
        return new MergeStats(s[0], s[1], s[2], s[3], s[4], s[5]);
    }

    /* ------------------------------------------------------------------ */
    /* Engine observability & slow-query flight recorder                   */
    /* ------------------------------------------------------------------ */

    /**
     * Exports a structured JSON observability snapshot (storage, buffer pool,
     * WAL, transactions, query cache, microsecond latency histograms, stream
     * consumer lag, and slow-query flight recorder).
     */
    public String metricsJson() {
        return Native.metricsJson(handle());
    }

    /**
     * Exports engine telemetry in Prometheus / OpenMetrics text exposition
     * format (version 0.0.4).
     */
    public String metricsPrometheus() {
        return Native.metricsPrometheus(handle());
    }

    /**
     * Resets cumulative counters, latency histograms, and recorded slow queries
     * while preserving live gauges.
     */
    public void resetMetrics() {
        Native.metricsReset(handle());
    }

    /**
     * Configures the slow-query flight recorder threshold in microseconds
     * ({@code 0} captures every executed query).
     *
     * @throws IllegalArgumentException if {@code thresholdUs} is negative
     */
    public void setSlowQueryThresholdMicros(long thresholdUs) {
        if (thresholdUs < 0) {
            throw new IllegalArgumentException(
                    "thresholdUs must not be negative: " + thresholdUs);
        }
        Native.setSlowQueryThresholdMicros(handle(), thresholdUs);
    }

    /** Clears all entries currently held in the slow-query flight recorder. */
    public void clearSlowQueries() {
        Native.clearSlowQueries(handle());
    }

    /** Starts building a declarative {@link AutoEmbedder} pipeline over this database. */
    public AutoEmbedder.Builder autoEmbed(String label, String sourceProperty, int dimensions) {
        return AutoEmbedder.builder(this, label, sourceProperty, dimensions);
    }

    /** Starts building a declarative {@link AutoEmbedder} pipeline backed by a local GGUF {@link Embedding.LocalEmbedder}. */
    public AutoEmbedder.Builder autoEmbedLocal(String label, String sourceProperty,
                                               Embedding.LocalEmbedder localEmbedder) {
        return AutoEmbedder.builderLocal(this, label, sourceProperty, localEmbedder);
    }

    /* ------------------------------------------------------------------ */
    /* Personalized PageRank & GraphRAG Context Retrieval                  */
    /* ------------------------------------------------------------------ */

    public List<PprNode> personalizedPageRank(long[] seeds, PprOptions options) {
        return personalizedPageRank(seeds, null, options);
    }

    public List<PprNode> personalizedPageRank(long[] seeds, double[] weights, PprOptions options) {
        PprOptions opts = options != null ? options : new PprOptions();
        long[] ids = seeds != null ? seeds : new long[0];
        Object[] raw = Native.graphPpr(
                handle(), ids, weights,
                opts.damping(), opts.epsilon(), opts.maxHops(),
                opts.maxResults(), opts.penalizeHubs());
        return zipPprResults(raw);
    }

    public ContextResult retrieveContext(ContextOptions options) {
        ContextOptions opts = options != null ? options : new ContextOptions();
        Long asOf = opts.asOfMs();
        Long refTime = opts.referenceTimeMs();
        Long winStart = opts.windowStartMs();
        Long winEnd = opts.windowEndMs();
        boolean useLocal = opts.useLocalEmbed() || (opts.embedModel() != null && !opts.embedModel().isEmpty());
        boolean useRerank = opts.useLocalRerank() || (opts.rerankModel() != null && !opts.rerankModel().isEmpty());
        Object[] raw = Native.retrieveContext(
                handle(),
                opts.query(),
                opts.queryVector(),
                opts.seeds(),
                opts.ftsLabel(),
                opts.ftsProperty(),
                opts.vectorLabel(),
                opts.vectorProperty(),
                opts.useHashEmbed(),
                opts.damping(),
                opts.epsilon(),
                opts.maxHops(),
                opts.maxNodes(),
                opts.maxTokens(),
                opts.penalizeHubs(),
                opts.activeOnly(),
                asOf != null,
                asOf != null ? asOf : 0L,
                opts.recencyHalfLifeMs(),
                refTime != null,
                refTime != null ? refTime : 0L,
                opts.recencyProperty(),
                opts.importanceProperty(),
                opts.importanceWeight(),
                useLocal,
                opts.embedModel(),
                useRerank,
                opts.rerankModel(),
                opts.rerankProperty(),
                winStart != null,
                winStart != null ? winStart : 0L,
                winEnd != null,
                winEnd != null ? winEnd : 0L,
                opts.windowStrict(),
                opts.filterProperty(),
                opts.filterValue());
        return ContextResult.fromNative(raw);
    }

    /**
     * Resolves an entity surface form across exact/folded, alias, fuzzy, and semantic vector tiers,
     * opening a write or read transaction automatically based on {@code options}.
     */
    public ResolveEntityResult resolveEntity(String label, String name) {
        return resolveEntity(label, name, null);
    }

    public ResolveEntityResult resolveEntity(String label, String name, ResolveEntityOptions options) {
        ResolveEntityOptions opts = options != null ? options : ResolveEntityOptions.defaults();
        boolean shouldMutate = (opts.createIfMissing() == null || opts.createIfMissing())
                || (opts.recordAlias() == null || opts.recordAlias());
        if (shouldMutate) {
            return write(tx -> tx.resolveEntity(label, name, opts));
        }
        return read(tx -> tx.resolveEntity(label, name, opts));
    }

    /**
     * Incrementally indexes a local directory, codebase, or Markdown/Obsidian vault into a knowledge graph
     * ({@code :Document}, {@code :Section}, {@code :Symbol}, {@code :HAS_SECTION}, {@code :NEXT_SECTION},
     * {@code :LINKS_TO}, {@code :DEFINES}, {@code :DEFINED_IN}, {@code :IMPORTS}, {@code :MENTIONS})
     * with O(1) SHA-256 unchanged-file skipping.
     */
    public IndexStats indexDirectory(String directoryPath) {
        return indexDirectory(directoryPath, null);
    }

    public IndexStats indexDirectory(Path directoryPath) {
        Objects.requireNonNull(directoryPath, "directoryPath");
        return indexDirectory(directoryPath.toString(), null);
    }

    public IndexStats indexDirectory(Path directoryPath, IndexOptions options) {
        Objects.requireNonNull(directoryPath, "directoryPath");
        return indexDirectory(directoryPath.toString(), options);
    }

    public IndexStats indexDirectory(String directoryPath, IndexOptions options) {
        if (directoryPath == null || directoryPath.isEmpty()) {
            throw new LatticeException(ErrorCode.INVALID_ARG, "directoryPath must not be null or empty");
        }
        IndexOptions opts = options != null ? options : IndexOptions.defaults();
        boolean useLocal = opts.useLocalEmbed() || (opts.embedModel() != null && !opts.embedModel().isEmpty());
        long[] s = Native.indexDirectory(
                handle(),
                directoryPath,
                Math.max(0L, opts.maxFileBytes()),
                Math.max(0L, opts.chunkMaxChars()),
                opts.embedModel(),
                Math.max(0, opts.hashEmbedDimensions()),
                !opts.pruneDeleted(),
                !opts.respectGitignore(),
                opts.useHashEmbed(),
                useLocal);
        return new IndexStats(s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7], s[8], s[9], s[10]);
    }

    /* ------------------------------------------------------------------ */
    /* Hierarchical Leiden Communities (Global GraphRAG)                   */
    /* ------------------------------------------------------------------ */

    /** Materializes or incrementally refreshes the multi-level {@code :Community} hierarchy with default options. */
    public HierarchyStats refreshHierarchy() {
        return refreshHierarchy(null);
    }

    /**
     * Materializes or incrementally refreshes the multi-level {@code :Community} hierarchy.
     * Unchanged communities preserve custom summaries and {@code dirty = false};
     * {@link #retrieveContext(ContextOptions)} automatically blends Global {@code :Community}
     * themes with Local PPR neighborhoods.
     */
    public HierarchyStats refreshHierarchy(HierarchyOptions options) {
        Object[] raw;
        if (options == null) {
            raw = Native.refreshHierarchy(handle(), false, 0, 0.0, 0.0, null, null, 0, false);
        } else {
            raw = Native.refreshHierarchy(
                    handle(),
                    true,
                    options.levels(),
                    options.baseResolution(),
                    options.resolutionScale(),
                    options.label(),
                    options.relationshipType(),
                    options.summaryMaxEntities(),
                    !options.incremental());
        }
        long[] counts = (long[]) raw[0];
        double modularity = (Double) raw[1];
        return new HierarchyStats(counts[0], counts[1], counts[2], counts[3], counts[4], modularity);
    }

    /**
     * Attaches a custom (e.g. LLM-generated) thematic summary to a {@code :Community} node,
     * clearing {@code dirty = false} and stamping {@code summarized_at}.
     */
    public void setCommunitySummary(long communityNodeId, String summary) {
        if (summary == null) {
            throw new LatticeException(ErrorCode.INVALID_ARG, "summary must not be null");
        }
        Native.setCommunitySummary(handle(), communityNodeId, summary);
    }

    /* ------------------------------------------------------------------ */
    /* Incremental Encrypted & Plaintext Snapshot Page Deltas (LSM1/LSD1)  */
    /* ------------------------------------------------------------------ */

    /**
     * Quiesces committed WAL state and exports the database's compact {@code LSM1}
     * block-digest manifest (works on both plaintext {@code .ltdb} databases and
     * encrypted {@code LENC} vaults).
     */
    public byte[] snapshotManifest() {
        return Native.databaseSnapshotManifest(handle());
    }

    /**
     * Quiesces committed WAL state and exports a self-contained bootstrap {@code LSD1}
     * snapshot delta.
     */
    public byte[] snapshotDiff() {
        return snapshotDiff(null);
    }

    /**
     * Quiesces committed WAL state and exports an {@code LSD1} binary page delta
     * relative to {@code baseManifest} (or a self-contained bootstrap delta when
     * {@code baseManifest} is {@code null} or empty).
     */
    public byte[] snapshotDiff(byte[] baseManifest) {
        return Native.databaseSnapshotDiff(handle(), baseManifest);
    }

    /**
     * Computes an {@code LSM1} block-digest manifest from raw database bytes
     * (plaintext {@code .ltdb} or zero-knowledge {@code LENC} ciphertext).
     */
    public static byte[] snapshotManifestBytes(byte[] dbBytes) {
        return Native.snapshotManifestBytes(dbBytes);
    }

    /**
     * Computes a self-contained bootstrap {@code LSD1} snapshot delta from {@code targetBytes}.
     */
    public static byte[] snapshotDiffBytes(byte[] targetBytes) {
        return snapshotDiffBytes(targetBytes, null);
    }

    /**
     * Computes an {@code LSD1} binary page delta for {@code targetBytes} relative
     * to {@code baseManifest} (or a self-contained bootstrap delta when {@code baseManifest}
     * is {@code null} or empty). Works identically on plaintext {@code .ltdb} and
     * encrypted {@code LENC} ciphertext without needing an encryption key.
     */
    public static byte[] snapshotDiffBytes(byte[] targetBytes, byte[] baseManifest) {
        return Native.snapshotDiffBytes(targetBytes, baseManifest);
    }

    /**
     * Applies an {@code LSD1} binary page delta onto {@code baseBytes} ({@code null} or
     * empty for bootstrap deltas) and verifies the resulting target image's full-file
     * {@code CRC32C} checksum byte-for-byte.
     */
    public static byte[] snapshotApplyBytes(byte[] baseBytes, byte[] deltaBytes) {
        return Native.snapshotApplyBytes(baseBytes, deltaBytes);
    }

    /**
     * Validates an {@code LSD1} delta's {@code CRC32C} trailer and returns its structural
     * metadata without requiring the base snapshot or encryption key.
     */
    public static SnapshotDeltaInfo snapshotInspectDelta(byte[] deltaBytes) {
        Object[] raw = Native.snapshotInspectDelta(deltaBytes);
        long[] f = (long[]) raw[0];
        byte[] dbId = (byte[]) raw[1];
        double savingsRatio = (Double) raw[2];
        return new SnapshotDeltaInfo(
                f[0] != 0,
                f[1] != 0,
                f[2],
                f[3],
                f[4],
                f[5],
                f[6],
                f[7],
                dbId,
                f[8],
                f[9],
                f[10],
                f[11],
                savingsRatio);
    }

    /* ------------------------------------------------------------------ */
    /* Content-addressed immutable blobs and zero-copy spans               */
    /* ------------------------------------------------------------------ */

    /** Reads the entire committed byte slice referenced by {@code span}. */
    public byte[] readSpan(Span span) {
        return readSpan(span, 0L, -1L);
    }

    /**
     * Reads {@code [offset .. offset + maxLength)} within committed {@code span}
     * without loading untouched chunks. Pass {@code maxLength < 0} to read through
     * the end of {@code span}.
     */
    public byte[] readSpan(Span span, long offset, long maxLength) {
        Objects.requireNonNull(span, "span");
        return Native.spanRead(handle(), 0L, span.blobId(), span.offset(), span.length(),
                offset, maxLength);
    }

    /** Reads committed {@code span} decoded as UTF-8 text. */
    public String readSpanText(Span span) {
        return new String(readSpan(span), StandardCharsets.UTF_8);
    }

    /** Reads {@code [offset .. offset + maxLength)} within committed {@code span} decoded as UTF-8 text. */
    public String readSpanText(Span span, long offset, long maxLength) {
        return new String(readSpan(span, offset, maxLength), StandardCharsets.UTF_8);
    }

    /**
     * Repacks fragmented ({@code < 50%} live) packed small-blob chunks without rewriting
     * any graph node or relationship records.
     */
    public BlobsGcStats blobsGc() {
        long[] raw = Native.blobsGc(handle());
        return new BlobsGcStats(raw[0], raw[1]);
    }

    static List<PprNode> zipPprResults(Object[] raw) {
        long[] ids = (long[]) raw[0];
        double[] scores = (double[]) raw[1];
        int[] hops = (int[]) raw[2];
        boolean[] isSeeds = (boolean[]) raw[3];
        List<PprNode> out = new ArrayList<>(ids.length);
        for (int i = 0; i < ids.length; i++) {
            out.add(new PprNode(ids[i], scores[i], hops[i], isSeeds[i]));
        }
        return out;
    }

    @Override
    public String toString() {
        return "Database[path=" + path + ", open=" + isOpen() + "]";
    }

    /** Suppress unused-import warning helper used by query row building. */
    static Map<String, Object> newRow() {
        return new LinkedHashMap<>();
    }
}
