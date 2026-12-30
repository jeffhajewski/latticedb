package io.latticedb;

/**
 * Native entry points. Package-private: all native methods live here so JNI
 * symbol names stay uniform and the public API classes remain free of
 * {@code native} declarations.
 */
final class Native {
    private Native() {
    }

    static {
        NativeLoader.load();
    }

    /* Database lifecycle */
    static native String version();

    static native long open(String path, boolean create, boolean readOnly,
                            int cacheSizeMB, int pageSize, boolean enableVector,
                            int vectorDimensions, boolean enableWal,
                            boolean enableAdjacencyCache, boolean lock,
                            int syncMode, int fullFsync, int vectorMetric,
                            int vectorM, int vectorEfConstruction,
                            int changefeedRetention, long changefeedRetentionValue);

    static native long openEncrypted(String path, String encryptionKey,
                                     boolean create, boolean readOnly,
                                     int cacheSizeMB, int pageSize, boolean enableVector,
                                     int vectorDimensions, boolean enableWal,
                                     boolean enableAdjacencyCache, boolean lock,
                                     int syncMode, int fullFsync, int vectorMetric,
                                     int vectorM, int vectorEfConstruction,
                                     int changefeedRetention, long changefeedRetentionValue);

    static native byte[] serialize(long db);

    static native long deserialize(byte[] bytes, int cacheSizeMB, int pageSize,
                                   boolean enableVector, int vectorDimensions,
                                   boolean enableWal, boolean enableAdjacencyCache,
                                   boolean lock, int syncMode, int fullFsync,
                                   int vectorMetric, int vectorM,
                                   int vectorEfConstruction, int changefeedRetention,
                                   long changefeedRetentionValue);

    static native void close(long db);

    static native long begin(long db, boolean readOnly);

    static native void commit(long txn);

    static native void rollback(long txn);

    /* Nodes */
    static native long nodeCreate(long txn, String label);

    static native void nodeAddLabel(long txn, long nodeId, String label);

    static native void nodeRemoveLabel(long txn, long nodeId, String label);

    static native void nodeDelete(long txn, long nodeId);

    static native void nodeDetachDelete(long txn, long nodeId);

    static native void nodeSetProperty(long txn, long nodeId, String key, Object value);

    static native Object nodeGetProperty(long txn, long nodeId, String key);

    static native Object nodeGetProperties(long txn, long nodeId);

    static native boolean nodeExists(long txn, long nodeId);

    static native String[] nodeGetLabels(long txn, long nodeId);

    static native long[] getNodesByLabelTxn(long txn, String label);

    static native long[] getAllNodesTxn(long txn);

    static native long[] getNodesByLabel(long db, String label);

    static native void createNodePropertyIndex(long db, String label, String property);

    static native void dropNodePropertyIndex(long db, String label, String property);

    static native long[] findNodesByLabelProperty(long txn, String label,
                                                  String property, Object value, int limit);

    static native void nodeSetVector(long txn, long nodeId, String key, float[] vector);

    static native float[] nodeGetVector(long txn, long nodeId, String key);

    static native void nodeRemoveVector(long txn, long nodeId, String key);

    static native boolean nodeHasVector(long txn, long nodeId, String key);

    /** Returns long[2]: nodeId, created (1 or 0). */
    static native long[] nodeUpsertByKey(long txn, String label, String keyProperty,
                                         Object keyValue, String[] propKeys, Object[] propValues);

    /** Returns long[2]: edgeId, supersededCount. */
    static native long[] edgeAssertTemporal(long txn, long sourceId, long targetId,
                                            String edgeType, long validFromMs,
                                            String[] propKeys, Object[] propValues,
                                            boolean disableSupersedeActive,
                                            boolean disableCoalesceSameTarget,
                                            String validFromKey, String validToKey);

    /** Returns long[2]: rootsProcessed, derivedAffected. */
    static native long[] forgetClosure(long txn, long[] rootNodeIds, int mode,
                                       String[] childEdgeTypes, boolean useCustomChildEdgeTypes,
                                       String[] provenanceEdgeTypes, boolean useCustomProvenanceEdgeTypes,
                                       String preserveProperty, String[] removeLabels,
                                       boolean hasTimestampMs, long timestampMs);

    static native long[] batchInsert(long txn, String label, float[][] vectors);

    /* Edges */
    static native long edgeCreate(long txn, long source, long target, String edgeType);

    static native void edgeDelete(long txn, long source, long target, String edgeType);

    static native void edgeSetProperty(long txn, long edgeId, String key, Object value);

    static native Object edgeGetProperty(long txn, long edgeId, String key);

    static native Object edgeGetProperties(long txn, long edgeId);

    static native void edgeRemoveProperty(long txn, long edgeId, String key);

    static native void createEdgePropertyIndex(long db, String edgeType, String property);

    static native void dropEdgePropertyIndex(long db, String edgeType, String property);

    static native long[] findEdgesByTypeProperty(long txn, String edgeType,
                                                 String property, Object value, int limit);

    /** Returns Object[2]: long[]{id,source,target}*n and String[] types. */
    static native Object[] edgesOutgoing(long txn, long nodeId);

    static native Object[] edgesIncoming(long txn, long nodeId);

    static native Object[] edgesOutgoingByType(long txn, long nodeId, String edgeType, int limit);

    static native Object[] edgesIncomingByType(long txn, long nodeId, String edgeType, int limit);

    static native Object[] edgesScan(long txn, String edgeType, int limit);

    /* Vector search */
    static native void createNodeVectorIndex(long db, String label, String property,
                                             int dimensions, int metric, int m,
                                             int efConstruction);

    static native void dropNodeVectorIndex(long db, String label, String property);

    static native boolean hasNodeVectorIndex(long db, String label, String property);

    /** Returns Object[2]: long[] nodeIds, float[] distances. */
    static native Object[] vectorSearch(long db, float[] vector, int k, int efSearch);

    static native Object[] vectorSearchTxn(long txn, float[] vector, int k, int efSearch);

    static native Object[] vectorSearchIndex(long db, String label, String property,
                                             float[] vector, int k, int efSearch);

    static native Object[] vectorSearchIndexTxn(long txn, String label, String property,
                                                float[] vector, int k, int efSearch);

    static native Object[] vectorSearchFiltered(long db, String label, String vectorProperty,
                                                float[] vector, int k, int efSearch,
                                                String filterProperty, Object filterValue);

    static native Object[] vectorSearchFilteredTxn(long txn, String label, String vectorProperty,
                                                   float[] vector, int k, int efSearch,
                                                   String filterProperty, Object filterValue);

    /* Full-text search */
    static native void createNodeFtsIndex(long db, String label, String property);

    static native void createNodeFtsIndexWithOptions(long db, String label, String property,
                                                     boolean stemming, boolean splitIdentifiers,
                                                     boolean trigrams, boolean stopWords,
                                                     boolean removeAccents);

    static native void dropNodeFtsIndex(long db, String label, String property);

    static native boolean hasNodeFtsIndex(long db, String label, String property);

    static native void createEdgeFtsIndex(long db, String edgeType, String property);

    static native void createEdgeFtsIndexWithOptions(long db, String edgeType, String property,
                                                     boolean stemming, boolean splitIdentifiers,
                                                     boolean trigrams, boolean stopWords,
                                                     boolean removeAccents);

    static native void dropEdgeFtsIndex(long db, String edgeType, String property);

    static native boolean hasEdgeFtsIndex(long db, String edgeType, String property);

    /** Returns Object[2]: long[] nodeIds, float[] scores. */
    static native Object[] ftsSearch(long db, String label, String property,
                                     String query, int limit);

    static native Object[] ftsSearchFuzzy(long db, String label, String property,
                                          String query, int limit,
                                          int maxDistance, int minTermLength);

    static native Object[] ftsSearchTxn(long txn, String label, String property,
                                        String query, int limit);

    static native Object[] ftsSearchFuzzyTxn(long txn, String label, String property,
                                             String query, int limit,
                                             int maxDistance, int minTermLength);

    static native Object[] ftsSearchFiltered(long db, String label, String property,
                                             String query, int limit,
                                             String filterProperty, Object filterValue);

    static native Object[] ftsSearchFilteredTxn(long txn, String label, String property,
                                                String query, int limit,
                                                String filterProperty, Object filterValue);

    /* Streams */
    static native void streamPublish(long txn, String stream, String kind, Object payload);

    static native long streamPublishGetSequence(long txn, String stream, String kind,
                                                Object payload);

    /** Returns Object[3]: long[] sequences, String[] kinds, Object[] payloads. */
    static native Object[] streamRead(long db, String stream, long afterSequence,
                                      int limit, int timeoutMs);

    /** Returns Object[2]: Long offset (nullable), Boolean exists. */
    static native Object[] streamGetOffset(long db, String stream, String consumer);

    static native long streamGetLastSequence(long db, String stream);

    static native void streamSetOffset(long txn, String stream, String consumer, long sequence);

    static native void streamTrim(long txn, String stream, long throughSequence);

    /** {retention mode, its value, oldest sequence held (0 for none), last sequence}. */
    static native long[] changefeedStatus(long db);

    static native long changefeedTrim(long db);

    /* Query engine */
    static native long queryPrepare(long db, String cypher);

    static native void queryBind(long query, String name, Object value);

    static native void queryBindVector(long query, String name, float[] vector);

    static native long queryExecute(long query, long txn);

    static native byte[] queryExecutePacked(long query, long txn);

    static native byte[] databaseQueryPacked(long db, String cypher,
                                             String[] paramNames, Object[] paramValues);

    static native boolean queryWrites(long db, String cypher);

    static native boolean resultNext(long result);

    static native int resultColumnCount(long result);

    static native String resultColumnName(long result, int index);

    static native Object resultGet(long result, int index);

    static native void resultFree(long result);

    static native void queryFree(long query);

    /* Query cache */
    static native void cacheClear(long db);

    /** Returns Object[3]: Integer entries, Long hits, Long misses. */
    static native Object[] cacheStats(long db);

    /* Checkpoints & Backup */
    /** Returns long[4]: pagesFlushed, durationNs, checkpointLsn, walTruncated (0 or 1). */
    static native long[] checkpoint(long db, int mode);

    static native void setAutoCheckpoint(long db, long maxWalFrames, long minIntervalMs);

    /** Returns long[4]: bytesCopied, pagesCopied, pagesFlushed, durationNs. */
    static native long[] backup(long db, String destPath);

    static native long fork(long db);

    static native String diffJson(long branchDb, long baseDb);

    /** Returns long[6]: nodesAdded, nodesModified, nodesDeleted, edgesAdded, edgesModified, edgesDeleted. */
    static native long[] mergeFork(long targetDb, long forkDb);

    /* Engine observability & slow-query flight recorder */
    static native String metricsJson(long db);

    static native String metricsPrometheus(long db);

    static native void metricsReset(long db);

    static native void setSlowQueryThresholdMicros(long db, long thresholdUs);

    static native void clearSlowQueries(long db);

    /* Embedding helpers */
    static native float[] hashEmbed(String text, int dimensions);

    static native long embeddingClientCreate(String endpoint, String model,
                                             int apiFormat, String apiKey, int timeoutMs);

    static native float[] embeddingClientEmbed(long client, String text);

    static native void embeddingClientFree(long client);

    /* Personalized PageRank & GraphRAG Context Retrieval */
    /** Returns Object[4]: long[] nodeIds, double[] scores, int[] hops, boolean[] isSeeds. */
    static native Object[] graphPpr(long db, long[] seedIds, double[] seedWeights,
                                    double damping, double epsilon, int maxHops,
                                    int maxResults, boolean penalizeHubs);

    static native Object[] graphPprTxn(long txn, long[] seedIds, double[] seedWeights,
                                       double damping, double epsilon, int maxHops,
                                       int maxResults, boolean penalizeHubs);

    /** Returns Object[12] decoded by ContextResult.fromNative(...). */
    static native Object[] retrieveContext(
            long db, String query, float[] queryVector, long[] seeds,
            String ftsLabel, String ftsProperty, String vectorLabel, String vectorProperty,
            boolean useHashEmbed, double damping, double epsilon,
            int maxHops, int maxNodes, int maxTokens, boolean penalizeHubs,
            boolean activeOnly, boolean hasAsOfMs, long asOfMs,
            long recencyHalfLifeMs, boolean hasReferenceTimeMs, long referenceTimeMs,
            String recencyProperty, String importanceProperty, double importanceWeight,
            boolean useLocalEmbed, String embedModel,
            boolean useLocalRerank, String rerankModel, String rerankProperty,
            boolean hasWindowStart, long windowStartMs,
            boolean hasWindowEnd, long windowEndMs, boolean windowStrict,
            String filterProperty, Object filterValue);

    static native Object[] retrieveContextTxn(
            long txn, String query, float[] queryVector, long[] seeds,
            String ftsLabel, String ftsProperty, String vectorLabel, String vectorProperty,
            boolean useHashEmbed, double damping, double epsilon,
            int maxHops, int maxNodes, int maxTokens, boolean penalizeHubs,
            boolean activeOnly, boolean hasAsOfMs, long asOfMs,
            long recencyHalfLifeMs, boolean hasReferenceTimeMs, long referenceTimeMs,
            String recencyProperty, String importanceProperty, double importanceWeight,
            boolean useLocalEmbed, String embedModel,
            boolean useLocalRerank, String rerankModel, String rerankProperty,
            boolean hasWindowStart, long windowStartMs,
            boolean hasWindowEnd, long windowEndMs, boolean windowStrict,
            String filterProperty, Object filterValue);

    /* Native GGUF local embeddings & cross-encoder reranking */
    static native float[] localEmbed(String text, String model);

    /** Returns Object[2]: float[] flatVectors, Integer dimensions. */
    static native Object[] localEmbedBatch(String[] texts, String model);

    /** Returns Object[3]: Integer dimensions, String backend, String path. */
    static native Object[] localEmbedInfo(String model, boolean pullIfMissing);

    static native float[] localRerank(String query, String[] documents, String model);

    /* High-throughput batched node & edge writes */
    static native long[] batchInsertNodes(long txn, String[][] labels,
                                          String[][] propKeys, Object[][] propValues);

    static native long[] batchInsertEdges(long txn, long[] sources, long[] targets,
                                          String[] types, String[][] propKeys, Object[][] propValues);

    /* 4-tier native entity resolution */
    /** Returns Object[5]: Boolean found, Boolean created, Long nodeId, Integer matchKind, Double confidence. */
    static native Object[] resolveEntity(
            long txn, String label, String name,
            String nameProperty, String aliasesProperty, String vectorProperty,
            float[] queryVector, int maxEditDistance, float maxVectorDistance,
            boolean disableFuzzy, boolean useHashEmbed,
            boolean createIfMissing, boolean recordAlias);

    /* Incremental directory / codebase / Markdown vault graph indexer */
    /** Returns long[11]: scanned, added, updated, unchanged, deleted, skipped, sections, symbols, links, embeddings, durationNs. */
    static native long[] indexDirectory(
            long db, String dirPath,
            long maxFileBytes, long chunkMaxChars,
            String embedModel, int hashEmbedDims,
            boolean disablePruneDeleted, boolean disableGitignore,
            boolean useHashEmbed, boolean useLocalEmbed);

    /* Hierarchical Leiden community materialization (Global GraphRAG) */
    /** Returns Object[2]: long[5] counts and Double modularity. */
    static native Object[] refreshHierarchy(
            long db, boolean hasOptions, int levels,
            double baseResolution, double resolutionScale,
            String label, String relationshipType,
            int summaryMaxEntities, boolean disableIncremental);

    static native void setCommunitySummary(long db, long communityNodeId, String summary);

    static native void setCommunitySummaryTxn(long txn, long communityNodeId, String summary);

    /* Incremental encrypted & plaintext snapshot manifests and page deltas (LSM1 / LSD1) */
    static native byte[] databaseSnapshotManifest(long db);

    static native byte[] databaseSnapshotDiff(long db, byte[] baseManifest);

    static native byte[] snapshotManifestBytes(byte[] dbBytes);

    static native byte[] snapshotDiffBytes(byte[] targetBytes, byte[] baseManifest);

    static native byte[] snapshotApplyBytes(byte[] baseBytes, byte[] deltaBytes);

    /** Returns Object[3]: long[12] fields, byte[16] dbId, Double savingsRatio. */
    static native Object[] snapshotInspectDelta(byte[] deltaBytes);

    /* Content-addressed immutable blobs and zero-copy spans */
    static native Span blobPut(long txn, byte[] data, boolean isText);

    static native byte[] spanRead(long db, long txn, long blobId, long offset, long length,
                                  long sliceOffset, long maxLen);

    /** Returns long[2]: chunksCompacted, bytesReclaimed. */
    static native long[] blobsGc(long db);

    /* Embedded CLI entrypoint */
    static native int cliRun(String[] argv);
}
