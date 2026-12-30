package io.latticedb;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * An active transaction. Obtained via {@link Database#beginRead()},
 * {@link Database#beginWrite()}, or the auto-managed {@code read}/
 * {@code write}/{@code query} helpers.
 *
 * <p>Commit or rollback ends the transaction; closing an uncommitted
 * transaction rolls it back.
 */
public final class Transaction implements AutoCloseable {
    private final Database db;
    private final boolean readOnly;
    private long handle;
    private boolean active = true;

    Transaction(Database db, boolean readOnly) {
        this.db = db;
        this.readOnly = readOnly;
        this.handle = Native.begin(db.handle(), readOnly);
    }

    public Database getDatabase() {
        return db;
    }

    public synchronized boolean isReadOnly() {
        return readOnly && active;
    }

    public synchronized boolean isActive() {
        return active;
    }

    /**
     * Commits the transaction. A committed handle must not be reused.
     *
     * <p>If the commit fails with {@link ErrorCode#TXN_ABORTED}, the native
     * transaction is already gone and this one is over: {@link #rollback()}
     * and {@link #close()} then do nothing. After any other failure it stays
     * open, and closing it rolls it back.</p>
     */
    public synchronized void commit() {
        ensureActive();
        try {
            Native.commit(handle);
        } catch (LatticeException e) {
            if (e.getErrorCode() == ErrorCode.TXN_ABORTED) {
                // The native side has retired the handle; it cannot be
                // committed or rolled back again.
                handle = 0;
                active = false;
            }
            throw e;
        }
        handle = 0;
        active = false;
    }

    /**
     * Rolls back the transaction. Rolling back an already-ended transaction
     * is a no-op (mirrors the Go binding), so try-with-resources cleanup is
     * always safe.
     */
    public synchronized void rollback() {
        if (!active) {
            return;
        }
        Native.rollback(handle);
        handle = 0;
        active = false;
    }

    @Override
    public synchronized void close() {
        rollback();
    }

    long handle() {
        if (!active) {
            throw new LatticeException(ErrorCode.TXN_ABORTED, "transaction is not active");
        }
        return handle;
    }

    private void ensureActive() {
        if (!active) {
            throw new LatticeException(ErrorCode.TXN_ABORTED, "transaction is not active");
        }
    }

    private void ensureWritable() {
        ensureActive();
        if (readOnly) {
            throw new LatticeException(ErrorCode.READ_ONLY,
                    "cannot write in a read-only transaction");
        }
    }

    /* ------------------------------------------------------------------ */
    /* Nodes                                                               */
    /* ------------------------------------------------------------------ */

    /** Creates a node with labels and properties. A property whose value is
     * null is left out, as in Cypher's CREATE. */
    public Node createNode(List<String> labels, Map<String, Object> properties) {
        ensureWritable();
        String first = labels == null || labels.isEmpty() ? "" : labels.get(0);
        long id = Native.nodeCreate(handle, first);
        if (labels != null) {
            for (int i = 1; i < labels.size(); i++) {
                Native.nodeAddLabel(handle, id, labels.get(i));
            }
        }
        Map<String, Object> props = new LinkedHashMap<>();
        if (properties != null) {
            for (Map.Entry<String, Object> e : properties.entrySet()) {
                Native.nodeSetProperty(handle, id, e.getKey(), e.getValue());
                if (e.getValue() != null) {
                    props.put(e.getKey(), e.getValue());
                }
            }
        }
        return new Node(id, labels == null ? List.of() : List.copyOf(labels), props);
    }

    public Node createNode(List<String> labels) {
        return createNode(labels, null);
    }

    public Node createNode() {
        return createNode(null, null);
    }

    /**
     * Deletes a node. A node that still has relationships is not deleted: this
     * throws {@link ErrorCode#HAS_RELATIONSHIPS}, as Cypher's {@code DELETE}
     * does, since deleting it alone would leave edges pointing at nothing. Use
     * {@link #detachDeleteNode(long)} to delete them with it. Deleting a node
     * that does not exist does nothing.
     */
    public void deleteNode(long nodeId) {
        ensureWritable();
        Native.nodeDelete(handle, nodeId);
    }

    /** Deletes a node and every relationship it has, as Cypher's
     * {@code DETACH DELETE} does. All of it is part of this transaction. */
    public void detachDeleteNode(long nodeId) {
        ensureWritable();
        Native.nodeDetachDelete(handle, nodeId);
    }

    public boolean nodeExists(long nodeId) {
        ensureActive();
        return Native.nodeExists(handle, nodeId);
    }

    /**
     * Loads a node by id with its labels and all of its properties; empty when
     * the node does not exist. To read one property, {@link #getProperty} is
     * cheaper.
     */
    public Optional<Node> getNode(long nodeId) {
        ensureActive();
        if (!Native.nodeExists(handle, nodeId)) {
            return Optional.empty();
        }
        return Optional.of(new Node(nodeId,
                List.of(Native.nodeGetLabels(handle, nodeId)),
                properties(Native.nodeGetProperties(handle, nodeId))));
    }

    public void addLabel(long nodeId, String label) {
        ensureWritable();
        Native.nodeAddLabel(handle, nodeId, label);
    }

    public void removeLabel(long nodeId, String label) {
        ensureWritable();
        Native.nodeRemoveLabel(handle, nodeId, label);
    }

    public List<Long> getNodesByLabel(String label) {
        ensureActive();
        return Database.toIdList(Native.getNodesByLabelTxn(handle, label));
    }

    /** Sets a property on a node. A null value removes the property, as
     * Cypher's {@code SET n.x = null} does; removing one the node does not
     * have does nothing. (Up to 0.18.0 it stored the null.) */
    public void setProperty(long nodeId, String key, Object value) {
        ensureWritable();
        Native.nodeSetProperty(handle, nodeId, key, value);
    }

    /** Property value, or empty when the key is absent. */
    public Optional<Object> getProperty(long nodeId, String key) {
        ensureActive();
        return Optional.ofNullable(Native.nodeGetProperty(handle, nodeId, key));
    }

    /**
     * Sets the node's vector. {@code key} must be {@code "embedding"} or
     * {@code ""}. Throws {@link ErrorCode#UNSUPPORTED} when the database was
     * created without a vector index, or for another key, and
     * {@link ErrorCode#INVALID_ARG} for a vector without the index's
     * dimensions or with a NaN or infinite element.
     */
    public void setVector(long nodeId, String key, float[] vector) {
        ensureWritable();
        // Another key is refused as unsupported before the index is looked at.
        if (key != null && !key.isEmpty() && !key.equals("embedding")) {
            Native.nodeSetVector(handle, nodeId, key, vector);
            return;
        }
        LatticeException.needingVectorIndex("set a vector", () -> {
            Native.nodeSetVector(handle, nodeId, key, vector);
            return null;
        });
    }

    /**
     * The node's vector as this transaction sees it, or empty when it has
     * none. {@code key} must be {@code "embedding"} or {@code ""}, as in
     * {@link #setVector}. Throws {@link ErrorCode#NOT_FOUND} when the node does
     * not exist.
     *
     * <p>Under the cosine metric, the default, a committed vector reads back
     * scaled to unit length: {@code {3, 4}} reads back as {@code {0.6, 0.8}}.
     * The direction, and so every cosine distance, is unchanged. Under the
     * euclidean and dot-product metrics it reads back as stored. A vector set
     * earlier in this transaction reads back as written.
     */
    public Optional<float[]> getVector(long nodeId, String key) {
        ensureActive();
        return Optional.ofNullable(Native.nodeGetVector(handle, nodeId, key));
    }

    /**
     * Removes the node's vector. The node keeps its labels and properties;
     * vector search no longer returns it. Removing a vector the node does not
     * have does nothing. Throws {@link ErrorCode#NOT_FOUND} when the node does
     * not exist.
     */
    public void removeVector(long nodeId, String key) {
        ensureWritable();
        Native.nodeRemoveVector(handle, nodeId, key);
    }

    /**
     * O(1) zero-float-copy check whether {@code nodeId} currently holds a vector
     * under {@code key} ({@code "embedding"}, {@code ""}, {@code null}, or a
     * declared scoped vector property name). Throws {@link ErrorCode#NOT_FOUND}
     * when {@code nodeId} does not exist.
     */
    public boolean hasVector(long nodeId, String key) {
        ensureActive();
        return Native.nodeHasVector(handle, nodeId, key);
    }

    /** Convenience overload checking the default {@code "embedding"} vector slot. */
    public boolean hasVector(long nodeId) {
        return hasVector(nodeId, "embedding");
    }

    /**
     * O(1) idempotent node create-or-update using a required declared
     * {@code (label, keyProperty)} equality index. A {@code null} value in
     * {@code properties} removes that property on an existing node.
     * Throws {@link ErrorCode#UNSUPPORTED} if no {@code (label, keyProperty)}
     * property index is declared.
     */
    public UpsertNodeResult upsertNodeByKey(String label, String keyProperty,
                                            Object keyValue, Map<String, Object> properties) {
        ensureWritable();
        String[][] keysBox = new String[1][];
        Object[][] valsBox = new Object[1][];
        extractPropertyEntries(properties, keysBox, valsBox);
        long[] raw = Native.nodeUpsertByKey(
                handle, label, keyProperty, keyValue, keysBox[0], valsBox[0]);
        return new UpsertNodeResult(raw[0], raw[1] != 0);
    }

    public UpsertNodeResult upsertNodeByKey(String label, String keyProperty, Object keyValue) {
        return upsertNodeByKey(label, keyProperty, keyValue, null);
    }

    /**
     * Finds node ids through a required explicit equality index. Throws
     * {@link ErrorCode#UNSUPPORTED} when the index does not exist.
     */
    public List<Long> findNodesByLabelProperty(String label, String property,
                                               Object value, int limit) {
        ensureActive();
        return Database.toIdList(
                Native.findNodesByLabelProperty(handle, label, property, value, limit));
    }

    /**
     * Inserts multiple vector-bearing nodes with the same label in one call.
     * Throws {@link ErrorCode#UNSUPPORTED}, and creates no node, when the
     * database was created without a vector index.
     */
    public List<Long> batchInsertVectors(String label, float[][] vectors) {
        ensureWritable();
        return Database.toIdList(LatticeException.needingVectorIndex(
                "insert nodes with vectors", () -> Native.batchInsert(handle, label, vectors)));
    }

    /**
     * Creates multiple labeled, property-bearing nodes in a single high-throughput FFI round-trip.
     * A {@code null} property value is skipped, matching Cypher {@code CREATE} semantics.
     */
    public List<Long> batchInsertNodes(List<NodeSpec> nodes) {
        ensureWritable();
        if (nodes == null || nodes.isEmpty()) {
            return List.of();
        }
        int n = nodes.size();
        String[][] labels2d = new String[n][];
        String[][] keys2d = new String[n][];
        Object[][] vals2d = new Object[n][];
        for (int i = 0; i < n; i++) {
            NodeSpec spec = nodes.get(i);
            List<String> lbls = spec.labels();
            labels2d[i] = lbls.toArray(new String[0]);
            Map<String, Object> props = spec.properties();
            if (props.isEmpty()) {
                keys2d[i] = new String[0];
                vals2d[i] = new Object[0];
            } else {
                String[] ks = new String[props.size()];
                Object[] vs = new Object[props.size()];
                int k = 0;
                for (Map.Entry<String, Object> entry : props.entrySet()) {
                    ks[k] = entry.getKey();
                    vs[k] = entry.getValue();
                    k++;
                }
                keys2d[i] = ks;
                vals2d[i] = vs;
            }
        }
        return Database.toIdList(Native.batchInsertNodes(handle, labels2d, keys2d, vals2d));
    }

    /* ------------------------------------------------------------------ */
    /* Edges                                                               */
    /* ------------------------------------------------------------------ */

    /** Creates an edge. Throws {@link ErrorCode#NOT_FOUND} if either node does
     * not exist as this transaction sees it. A property whose value is null is
     * left out. */
    public Edge createEdge(long sourceId, long targetId, String type,
                           Map<String, Object> properties) {
        ensureWritable();
        long edgeId = Native.edgeCreate(handle, sourceId, targetId, type);
        Map<String, Object> props = new LinkedHashMap<>();
        if (properties != null) {
            for (Map.Entry<String, Object> e : properties.entrySet()) {
                Native.edgeSetProperty(handle, edgeId, e.getKey(), e.getValue());
                if (e.getValue() != null) {
                    props.put(e.getKey(), e.getValue());
                }
            }
        }
        return new Edge(edgeId, sourceId, targetId, type, props);
    }

    public Edge createEdge(long sourceId, long targetId, String type) {
        return createEdge(sourceId, targetId, type, null);
    }

    /**
     * Creates multiple typed, property-bearing edges in a single high-throughput FFI round-trip.
     * A {@code null} property value is skipped, matching Cypher {@code CREATE} semantics.
     */
    public List<Long> batchInsertEdges(List<EdgeSpec> edges) {
        ensureWritable();
        if (edges == null || edges.isEmpty()) {
            return List.of();
        }
        int n = edges.size();
        long[] sources = new long[n];
        long[] targets = new long[n];
        String[] types = new String[n];
        String[][] keys2d = new String[n][];
        Object[][] vals2d = new Object[n][];
        for (int i = 0; i < n; i++) {
            EdgeSpec spec = edges.get(i);
            sources[i] = spec.sourceId();
            targets[i] = spec.targetId();
            types[i] = spec.type();
            Map<String, Object> props = spec.properties();
            if (props.isEmpty()) {
                keys2d[i] = new String[0];
                vals2d[i] = new Object[0];
            } else {
                String[] ks = new String[props.size()];
                Object[] vs = new Object[props.size()];
                int k = 0;
                for (Map.Entry<String, Object> entry : props.entrySet()) {
                    ks[k] = entry.getKey();
                    vs[k] = entry.getValue();
                    k++;
                }
                keys2d[i] = ks;
                vals2d[i] = vs;
            }
        }
        return Database.toIdList(Native.batchInsertEdges(handle, sources, targets, types, keys2d, vals2d));
    }

    public void deleteEdge(long sourceId, long targetId, String type) {
        ensureWritable();
        Native.edgeDelete(handle, sourceId, targetId, type);
    }

    /** Sets a property on an edge. A null value removes the property, as
     * {@link #setProperty} does. */
    public void setEdgeProperty(long edgeId, String key, Object value) {
        ensureWritable();
        Native.edgeSetProperty(handle, edgeId, key, value);
    }

    public Optional<Object> getEdgeProperty(long edgeId, String key) {
        ensureActive();
        return Optional.ofNullable(Native.edgeGetProperty(handle, edgeId, key));
    }

    public void removeEdgeProperty(long edgeId, String key) {
        ensureWritable();
        Native.edgeRemoveProperty(handle, edgeId, key);
    }

    /**
     * Finds edge ids through a required explicit equality index. Throws
     * {@link ErrorCode#UNSUPPORTED} when the index does not exist.
     */
    public List<Long> findEdgesByTypeProperty(String edgeType, String property,
                                              Object value, int limit) {
        ensureActive();
        return Database.toIdList(
                Native.findEdgesByTypeProperty(handle, edgeType, property, value, limit));
    }

    public List<Edge> getOutgoingEdges(long nodeId) {
        ensureActive();
        return toEdges(Native.edgesOutgoing(handle, nodeId));
    }

    public List<Edge> getIncomingEdges(long nodeId) {
        ensureActive();
        return toEdges(Native.edgesIncoming(handle, nodeId));
    }

    public List<Edge> getOutgoingEdgesByType(long nodeId, String edgeType, int limit) {
        ensureActive();
        return toEdges(Native.edgesOutgoingByType(handle, nodeId, edgeType, limit));
    }

    public List<Edge> getIncomingEdgesByType(long nodeId, String edgeType, int limit) {
        ensureActive();
        return toEdges(Native.edgesIncomingByType(handle, nodeId, edgeType, limit));
    }

    /** Scans edges of a type ({@code null} = all). Admin/rebuild use. */
    public List<Edge> scanEdges(String edgeType, int limit) {
        ensureActive();
        return toEdges(Native.edgesScan(handle, edgeType, limit));
    }

    /**
     * Asserts a temporal relationship with SQL:2011-style functional supersession
     * and optional same-target coalescing ({@code lattice_edge_assert_temporal}).
     */
    public TemporalEdgeResult assertTemporalEdge(TemporalEdgeOptions options) {
        Objects.requireNonNull(options, "options");
        ensureWritable();
        String[][] keysBox = new String[1][];
        Object[][] valsBox = new Object[1][];
        extractPropertyEntries(options.properties(), keysBox, valsBox);
        long[] raw = Native.edgeAssertTemporal(
                handle,
                options.sourceId(),
                options.targetId(),
                options.edgeType(),
                options.validFromMs(),
                keysBox[0],
                valsBox[0],
                !options.supersedeActive(),
                !options.coalesceSameTarget(),
                options.validFromKey(),
                options.validToKey());
        return new TemporalEdgeResult(raw[0], raw[1]);
    }

    public TemporalEdgeResult assertTemporalEdge(long sourceId, long targetId,
                                                 String edgeType, long validFromMs) {
        return assertTemporalEdge(TemporalEdgeOptions.of(sourceId, targetId, edgeType, validFromMs));
    }

    public TemporalEdgeResult assertTemporalEdge(long sourceId, long targetId,
                                                 String edgeType, long validFromMs,
                                                 Map<String, Object> properties) {
        return assertTemporalEdge(
                TemporalEdgeOptions.of(sourceId, targetId, edgeType, validFromMs).properties(properties));
    }

    /**
     * Invalidates {@code rootNodeIds} and their transitive provenance closure
     * using {@link ForgetMode#TOMBSTONE}.
     */
    public ForgetClosureStats forgetClosure(List<Long> rootNodeIds) {
        return forgetClosure(rootNodeIds, ForgetClosureOptions.defaults());
    }

    /**
     * Invalidates {@code rootNodeIds} and their transitive provenance closure
     * ({@code lattice_forget_closure}), scrubbing FTS and HNSW vector indexes
     * with zero leakage.
     */
    public ForgetClosureStats forgetClosure(List<Long> rootNodeIds, ForgetClosureOptions options) {
        ensureWritable();
        ForgetClosureOptions opts = options != null ? options : ForgetClosureOptions.defaults();
        long[] roots;
        if (rootNodeIds == null || rootNodeIds.isEmpty()) {
            roots = new long[0];
        } else {
            roots = new long[rootNodeIds.size()];
            for (int i = 0; i < rootNodeIds.size(); i++) {
                roots[i] = Objects.requireNonNull(rootNodeIds.get(i), "rootNodeId");
            }
        }
        List<String> childTypes = opts.childEdgeTypes();
        List<String> provTypes = opts.provenanceEdgeTypes();
        List<String> remLabels = opts.removeLabels();
        Long ts = opts.timestampMs();
        long[] raw = Native.forgetClosure(
                handle,
                roots,
                opts.mode().code(),
                childTypes != null ? childTypes.toArray(new String[0]) : null,
                childTypes != null,
                provTypes != null ? provTypes.toArray(new String[0]) : null,
                provTypes != null,
                opts.preserveProperty(),
                remLabels != null && !remLabels.isEmpty() ? remLabels.toArray(new String[0]) : null,
                ts != null,
                ts != null ? ts : 0L);
        return new ForgetClosureStats(raw[0], raw[1]);
    }

    private static void extractPropertyEntries(Map<String, Object> props,
                                               String[][] keysOut, Object[][] valsOut) {
        if (props == null || props.isEmpty()) {
            keysOut[0] = new String[0];
            valsOut[0] = new Object[0];
            return;
        }
        String[] ks = new String[props.size()];
        Object[] vs = new Object[props.size()];
        int i = 0;
        for (Map.Entry<String, Object> entry : props.entrySet()) {
            ks[i] = entry.getKey();
            vs[i] = entry.getValue();
            i++;
        }
        keysOut[0] = ks;
        valsOut[0] = vs;
    }

    /** A property map as the native side returns it: names to values. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> properties(Object map) {
        return (Map<String, Object>) map;
    }

    private List<Edge> toEdges(Object[] packed) {
        long[] triples = (long[]) packed[0];
        String[] types = (String[]) packed[1];
        List<Edge> edges = new ArrayList<>(types.length);
        for (int i = 0; i < types.length; i++) {
            edges.add(new Edge(triples[3 * i], triples[3 * i + 1],
                    triples[3 * i + 2], types[i],
                    properties(Native.edgeGetProperties(handle, triples[3 * i]))));
        }
        return edges;
    }

    /* ------------------------------------------------------------------ */
    /* Search (transaction-scoped)                                         */
    /* ------------------------------------------------------------------ */

    /**
     * Vector search within this transaction's snapshot. Throws
     * {@link ErrorCode#UNSUPPORTED} when the database was created without a
     * vector index.
     */
    public List<VectorSearchResult> queryVector(float[] vector, int k, int efSearch) {
        ensureActive();
        return Database.zipVectorResults(LatticeException.needingVectorIndex(
                "search vectors", () -> Native.vectorSearchTxn(handle, vector, k, efSearch)));
    }

    /** Searches one declared scoped {@code (label, property)} vector index within this transaction. */
    public List<VectorSearchResult> queryVector(String label, String property,
                                                float[] vector, int k, int efSearch) {
        ensureActive();
        return Database.zipVectorResults(
                Native.vectorSearchIndexTxn(handle, label, property, vector, k, efSearch));
    }

    /**
     * Pre-filtered HNSW vector similarity search within this transaction's snapshot.
     * Pass {@code null} or {@code ""} for {@code label} and {@code vectorProperty}
     * to search the global vector index.
     */
    public List<VectorSearchResult> vectorSearchFiltered(
            String label, String vectorProperty, float[] queryVector,
            int k, int efSearch, String filterProperty, Object filterValue) {
        ensureActive();
        boolean globalVec = (vectorProperty == null || vectorProperty.isEmpty());
        Object[] out = globalVec
                ? LatticeException.needingVectorIndex("search vectors", () ->
                        Native.vectorSearchFilteredTxn(handle, label, vectorProperty, queryVector,
                                k, efSearch, filterProperty, filterValue))
                : Native.vectorSearchFilteredTxn(handle, label, vectorProperty, queryVector,
                        k, efSearch, filterProperty, filterValue);
        return Database.zipVectorResults(out);
    }

    /** Searches one declared index within this transaction's snapshot. */
    public List<FTSSearchResult> ftsSearch(String label, String property,
                                           String query, FTSSearchOptions opts) {
        ensureActive();
        return Database.zipFtsResults(Native.ftsSearchTxn(handle, label, property, query,
                opts == null ? 10 : opts.limit()));
    }

    /**
     * Fuzzy search of one declared index within this transaction's snapshot.
     *
     * <p>Text this transaction has written but not committed is matched by term
     * presence rather than edit distance, so a typo will not find a document the
     * transaction has only just written.
     */
    public List<FTSSearchResult> ftsSearchFuzzy(String label, String property,
                                                String query, FTSSearchOptions opts) {
        ensureActive();
        Object[] out = Native.ftsSearchFuzzyTxn(handle, label, property, query,
                opts == null ? 10 : opts.limit(),
                opts == null ? 0 : opts.maxDistance(),
                opts == null ? 0 : opts.minTermLength());
        return Database.zipFtsResults(out);
    }

    /**
     * Pre-filtered BM25 full-text search within this transaction's snapshot.
     */
    public List<FTSSearchResult> ftsSearchFiltered(
            String label, String property, String query, int limit,
            String filterProperty, Object filterValue) {
        ensureActive();
        Object[] out = Native.ftsSearchFilteredTxn(
                handle, label, property, query, limit, filterProperty, filterValue);
        return Database.zipFtsResults(out);
    }

    /* ------------------------------------------------------------------ */
    /* Streams (write side)                                                */
    /* ------------------------------------------------------------------ */

    /** Publishes a record; kind {@code null} defaults to "message". */
    public void publishStream(String stream, String kind, Object payload) {
        ensureWritable();
        Native.streamPublish(handle, stream, kind, payload);
    }

    /** Publishes and returns the sequence assigned within this transaction. */
    public long publishStreamGetSequence(String stream, String kind, Object payload) {
        ensureWritable();
        return Native.streamPublishGetSequence(handle, stream, kind, payload);
    }

    public void setStreamOffset(String stream, String consumer, long sequence) {
        ensureWritable();
        Native.streamSetOffset(handle, stream, consumer, sequence);
    }

    public void trimStream(String stream, long throughSequence) {
        ensureWritable();
        Native.streamTrim(handle, stream, throughSequence);
    }

    /* ------------------------------------------------------------------ */
    /* Query                                                               */
    /* ------------------------------------------------------------------ */

    /** Prepares, binds and executes a Cypher query inside this transaction. */
    public QueryResult query(String cypher, Map<String, Object> parameters) {
        ensureActive();
        long q = Native.queryPrepare(db.handle(), cypher);
        try {
            if (parameters != null) {
                for (Map.Entry<String, Object> e : parameters.entrySet()) {
                    if (e.getValue() instanceof float[] vector) {
                        Native.queryBindVector(q, e.getKey(), vector);
                    } else {
                        Native.queryBind(q, e.getKey(), e.getValue());
                    }
                }
            }
            byte[] packed = Native.queryExecutePacked(q, handle);
            return PackedResultDecoder.decode(packed);
        } finally {
            Native.queryFree(q);
        }
    }

    public QueryResult query(String cypher) {
        return query(cypher, null);
    }

    /* ------------------------------------------------------------------ */
    /* Personalized PageRank & GraphRAG Context Retrieval                  */
    /* ------------------------------------------------------------------ */

    public List<PprNode> personalizedPageRank(long[] seeds, PprOptions options) {
        return personalizedPageRank(seeds, null, options);
    }

    public List<PprNode> personalizedPageRank(long[] seeds, double[] weights, PprOptions options) {
        ensureActive();
        PprOptions opts = options != null ? options : new PprOptions();
        long[] ids = seeds != null ? seeds : new long[0];
        Object[] raw = Native.graphPprTxn(
                handle, ids, weights,
                opts.damping(), opts.epsilon(), opts.maxHops(),
                opts.maxResults(), opts.penalizeHubs());
        return Database.zipPprResults(raw);
    }

    public ContextResult retrieveContext(ContextOptions options) {
        ensureActive();
        ContextOptions opts = options != null ? options : new ContextOptions();
        Long asOf = opts.asOfMs();
        Long refTime = opts.referenceTimeMs();
        Long winStart = opts.windowStartMs();
        Long winEnd = opts.windowEndMs();
        boolean useLocal = opts.useLocalEmbed() || (opts.embedModel() != null && !opts.embedModel().isEmpty());
        boolean useRerank = opts.useLocalRerank() || (opts.rerankModel() != null && !opts.rerankModel().isEmpty());
        Object[] raw = Native.retrieveContextTxn(
                handle,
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
     * Resolves an entity surface form across exact/folded, alias, fuzzy, and semantic vector tiers
     * inside this transaction.
     */
    public ResolveEntityResult resolveEntity(String label, String name) {
        return resolveEntity(label, name, null);
    }

    public ResolveEntityResult resolveEntity(String label, String name, ResolveEntityOptions options) {
        ensureActive();
        ResolveEntityOptions opts = options != null ? options : ResolveEntityOptions.defaults();
        boolean effectiveCreate = opts.createIfMissing() != null ? opts.createIfMissing() : !readOnly;
        boolean effectiveRecord = opts.recordAlias() != null ? opts.recordAlias() : !readOnly;
        if (readOnly && effectiveCreate) {
            throw new LatticeException(ErrorCode.READ_ONLY,
                    "cannot resolveEntity with createIfMissing=true in a read-only transaction");
        }

        float[] qVec = opts.queryVector();
        if ((qVec == null || qVec.length == 0) && opts.useLocalEmbed() && name != null && !name.isEmpty()) {
            qVec = Embedding.localEmbed(name, opts.embedModel());
        }

        String aliasesProp = opts.aliasesProperty() != null ? opts.aliasesProperty() : "";
        boolean disableFuzzy = opts.disableFuzzy() || opts.maxEditDistance() <= 0;
        int maxDist = disableFuzzy ? 0 : opts.maxEditDistance();

        Object[] raw = Native.resolveEntity(
                handle,
                label,
                name,
                opts.nameProperty(),
                aliasesProp,
                opts.vectorProperty(),
                qVec,
                maxDist,
                opts.maxVectorDistance(),
                disableFuzzy,
                opts.useHashEmbed(),
                effectiveCreate,
                effectiveRecord);
        return new ResolveEntityResult(
                (Boolean) raw[0],
                (Boolean) raw[1],
                (Long) raw[2],
                EntityMatchKind.fromCode((Integer) raw[3]),
                (Double) raw[4]);
    }

    /**
     * Attaches a custom (e.g. LLM-generated) thematic summary to a {@code :Community} node
     * inside this write transaction, clearing {@code dirty = false} and stamping {@code summarized_at}.
     */
    public void setCommunitySummary(long communityNodeId, String summary) {
        ensureWritable();
        if (summary == null) {
            throw new LatticeException(ErrorCode.INVALID_ARG, "summary must not be null");
        }
        Native.setCommunitySummaryTxn(handle, communityNodeId, summary);
    }

    /* ------------------------------------------------------------------ */
    /* Content-addressed immutable blobs and zero-copy spans               */
    /* ------------------------------------------------------------------ */

    /**
     * Stages {@code data} as a BLAKE3-deduplicated immutable blob inside this
     * write transaction and returns a {@link Span} covering the full payload.
     */
    public Span putBlob(byte[] data, boolean isText) {
        ensureWritable();
        Objects.requireNonNull(data, "data");
        return Native.blobPut(handle, data, isText);
    }

    /** Stages raw binary {@code data} as a content-addressed blob. */
    public Span putBlob(byte[] data) {
        return putBlob(data, false);
    }

    /** Stages UTF-8 {@code text} as a validated text blob. */
    public Span putTextBlob(String text) {
        Objects.requireNonNull(text, "text");
        return putBlob(text.getBytes(StandardCharsets.UTF_8), true);
    }

    /** Reads the entire byte slice referenced by {@code span} inside this transaction's snapshot. */
    public byte[] readSpan(Span span) {
        return readSpan(span, 0L, -1L);
    }

    /**
     * Reads {@code [offset .. offset + maxLength)} within {@code span} inside this
     * transaction's snapshot (including uncommitted blobs staged in this transaction).
     * Pass {@code maxLength < 0} to read through the end of {@code span}.
     */
    public byte[] readSpan(Span span, long offset, long maxLength) {
        ensureActive();
        Objects.requireNonNull(span, "span");
        return Native.spanRead(db.handle(), handle, span.blobId(), span.offset(), span.length(),
                offset, maxLength);
    }

    /** Reads {@code span} decoded as UTF-8 text inside this transaction's snapshot. */
    public String readSpanText(Span span) {
        return new String(readSpan(span), StandardCharsets.UTF_8);
    }

    /** Reads {@code [offset .. offset + maxLength)} within {@code span} decoded as UTF-8 text. */
    public String readSpanText(Span span, long offset, long maxLength) {
        return new String(readSpan(span, offset, maxLength), StandardCharsets.UTF_8);
    }
}
