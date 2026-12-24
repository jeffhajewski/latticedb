package io.latticedb;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Durable, batch-atomic reactive worker over LatticeDB's built-in changefeed
 * ({@code __lattice_changes}).
 *
 * <p>Polls batches starting at the durable consumer offset persisted for
 * {@code consumer}, filters matching graph mutations, runs {@code handler}
 * inside a write transaction, and commits the handler's graph/vector
 * enrichments together with the updated consumer offset atomically.
 */
public final class ChangefeedWorker implements AutoCloseable {
    public static final String CHANGES_STREAM = "__lattice_changes";

    public enum OnTrimmedPolicy {
        ERROR,
        RESET
    }

    private final Database db;
    private final String consumer;
    private final BiConsumer<List<StreamRecord>, Transaction> handler;
    private final int batchSize;
    private final int pollTimeoutMs;
    private final long startAfterSequence;
    private final Set<String> kinds;
    private final Set<String> labels;
    private final Set<String> edgeTypes;
    private final Set<String> properties;
    private final Set<String> ignoreProperties;
    private final OnTrimmedPolicy onTrimmed;
    private final Consumer<Throwable> onError;

    private final Object lifecycleLock = new Object();
    private volatile boolean stopRequested = false;
    private volatile Thread workerThread = null;
    private volatile Throwable lastError = null;

    private ChangefeedWorker(Builder builder) {
        this.db = builder.db;
        this.consumer = builder.consumer;
        this.handler = builder.handler;
        this.batchSize = builder.batchSize;
        this.pollTimeoutMs = builder.pollTimeoutMs;
        this.startAfterSequence = builder.startAfterSequence;
        this.kinds = builder.kinds;
        this.labels = builder.labels;
        this.edgeTypes = builder.edgeTypes;
        this.properties = builder.properties;
        this.ignoreProperties = builder.ignoreProperties;
        this.onTrimmed = builder.onTrimmed;
        this.onError = builder.onError;
    }

    public static Builder builder(Database db, String consumer,
                                  BiConsumer<List<StreamRecord>, Transaction> handler) {
        return new Builder(db, consumer, handler);
    }

    public String consumer() {
        return consumer;
    }

    public boolean isRunning() {
        Thread t = workerThread;
        return t != null && t.isAlive();
    }

    public Optional<Throwable> lastError() {
        return Optional.ofNullable(lastError);
    }

    public long currentOffset() {
        OptionalLong saved = db.getStreamOffset(CHANGES_STREAM, consumer);
        return saved.isPresent() ? saved.getAsLong() : startAfterSequence;
    }

    /** Polls and atomically processes at most one batch without waiting. */
    public int step() {
        return step(0);
    }

    /** Polls and atomically processes at most one batch, waiting up to {@code timeoutMs}. */
    public int step(int timeoutMs) {
        if (timeoutMs < 0) {
            throw new IllegalArgumentException("timeoutMs must be non-negative");
        }
        return stepBatch(timeoutMs)[1];
    }

    /** Processes all currently available changefeed batches without waiting. */
    public int drain() {
        return drain(0);
    }

    /**
     * Processes currently available changefeed batches without waiting,
     * stopping after at most {@code maxBatches} batches when positive.
     */
    public int drain(int maxBatches) {
        int totalMatched = 0;
        int batches = 0;
        while (true) {
            if (maxBatches > 0 && batches >= maxBatches) {
                break;
            }
            int[] counts = stepBatch(0);
            totalMatched += counts[1];
            batches++;
            if (counts[0] == 0) {
                break;
            }
        }
        return totalMatched;
    }

    /** Starts polling and processing changefeed batches on a background daemon thread. */
    public void start() {
        synchronized (lifecycleLock) {
            if (workerThread != null && workerThread.isAlive()) {
                return;
            }
            stopRequested = false;
            lastError = null;
            Thread t = new Thread(this::runLoop, "lattice-changefeed-" + consumer);
            t.setDaemon(true);
            workerThread = t;
            t.start();
        }
    }

    /** Signals the background worker thread to stop and waits up to 5 seconds. */
    public void stop() {
        stop(5_000L);
    }

    public void stop(long joinTimeoutMs) {
        stopRequested = true;
        Thread t;
        synchronized (lifecycleLock) {
            t = workerThread;
        }
        if (t != null && t != Thread.currentThread()) {
            try {
                t.join(Math.max(0L, joinTimeoutMs));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        synchronized (lifecycleLock) {
            if (workerThread == t && (t == null || !t.isAlive())) {
                workerThread = null;
            }
        }
    }

    @Override
    public void close() {
        stop();
    }

    private void runLoop() {
        while (!stopRequested) {
            try {
                stepBatch(pollTimeoutMs);
            } catch (Throwable err) {
                lastError = err;
                if (onError != null) {
                    onError.accept(err);
                } else {
                    stopRequested = true;
                    break;
                }
            }
        }
    }

    private int[] stepBatch(int timeoutMs) {
        long afterSeq = currentOffset();
        List<StreamRecord> batch;
        boolean resetApplied = false;

        try {
            batch = db.changes(afterSeq, batchSize, timeoutMs);
        } catch (ChangesTrimmedException trimmed) {
            if (onTrimmed != OnTrimmedPolicy.RESET) {
                throw trimmed;
            }
            resetApplied = true;
            batch = db.changes(0L, batchSize, timeoutMs);
        }

        if (batch.isEmpty()) {
            if (resetApplied) {
                db.write(tx -> {
                    tx.setStreamOffset(CHANGES_STREAM, consumer, 0L);
                    return null;
                });
            }
            return new int[]{0, 0};
        }

        long lastSeq = batch.get(batch.size() - 1).sequence();
        List<StreamRecord> finalBatch = batch;
        int matchedCount = db.write(tx -> {
            List<StreamRecord> matched = filterBatch(finalBatch, tx);
            if (!matched.isEmpty()) {
                handler.accept(matched, tx);
            }
            tx.setStreamOffset(CHANGES_STREAM, consumer, lastSeq);
            return matched.size();
        });
        return new int[]{batch.size(), matchedCount};
    }

    private List<StreamRecord> filterBatch(List<StreamRecord> batch, Transaction tx) {
        Map<Long, Set<String>> nodeLabelsCache = new HashMap<>();
        Map<Long, String> edgeTypeCache = new HashMap<>();

        if (labels != null) {
            for (StreamRecord rec : batch) {
                if ("node.label_add".equals(rec.kind()) && rec.payload() instanceof Map<?, ?> map) {
                    Long nid = asLongId(map.get("node_id"));
                    Object lbl = map.get("label");
                    if (nid != null && lbl instanceof String labelStr) {
                        nodeLabelsCache.computeIfAbsent(nid, k -> new HashSet<>()).add(labelStr);
                    }
                }
            }
        }

        if (edgeTypes != null) {
            for (StreamRecord rec : batch) {
                if (rec.payload() instanceof Map<?, ?> map) {
                    Long eid = asLongId(map.get("edge_id"));
                    Object etype = map.get("type");
                    if (eid != null && etype instanceof String typeStr) {
                        edgeTypeCache.put(eid, typeStr);
                    }
                }
            }
        }

        List<StreamRecord> matched = new ArrayList<>(batch.size());
        for (StreamRecord rec : batch) {
            if (matchesRecord(rec, tx, nodeLabelsCache, edgeTypeCache)) {
                matched.add(rec);
            }
        }
        return matched;
    }

    private boolean matchesRecord(StreamRecord rec, Transaction tx,
                                  Map<Long, Set<String>> nodeLabelsCache,
                                  Map<Long, String> edgeTypeCache) {
        if (kinds != null && !kinds.contains(rec.kind())) {
            return false;
        }

        Map<?, ?> payload = rec.payload() instanceof Map<?, ?> m ? m : Map.of();
        Object rawKey = payload.get("key");
        String propKey = rawKey instanceof String s ? s : null;

        if (ignoreProperties != null && propKey != null && ignoreProperties.contains(propKey)) {
            return false;
        }

        if (properties != null && (propKey == null || !properties.contains(propKey))) {
            return false;
        }

        if (labels == null && edgeTypes == null) {
            return true;
        }

        String entity = payload.get("entity") instanceof String s ? s : null;
        if (entity == null) {
            if (rec.kind().startsWith("edge.")) {
                entity = "edge";
            } else if (rec.kind().startsWith("node.")) {
                entity = "node";
            }
        }

        if ("node".equals(entity)) {
            if (labels == null) {
                return false;
            }
            if (payload.get("label") instanceof String evLabel && labels.contains(evLabel)) {
                return true;
            }
            Long nodeId = asLongId(payload.get("node_id"));
            if (nodeId != null) {
                Set<String> resolved = resolveNodeLabels(nodeId, tx, nodeLabelsCache);
                for (String lbl : resolved) {
                    if (labels.contains(lbl)) {
                        return true;
                    }
                }
            }
            return false;
        }

        if ("edge".equals(entity)) {
            if (edgeTypes == null) {
                return false;
            }
            if (payload.get("type") instanceof String evType) {
                return edgeTypes.contains(evType);
            }
            Long edgeId = asLongId(payload.get("edge_id"));
            if (edgeId != null && edgeTypeCache.containsKey(edgeId)) {
                return edgeTypes.contains(edgeTypeCache.get(edgeId));
            }
            return false;
        }

        return false;
    }

    private static Set<String> resolveNodeLabels(long nodeId, Transaction tx,
                                                 Map<Long, Set<String>> cache) {
        Set<String> merged = new HashSet<>(cache.getOrDefault(nodeId, Set.of()));
        tx.getNode(nodeId).ifPresent(node -> merged.addAll(node.labels()));
        cache.put(nodeId, merged);
        return merged;
    }

    private static Long asLongId(Object value) {
        if (value instanceof Number n) {
            return n.longValue();
        }
        return null;
    }

    public static final class Builder {
        private final Database db;
        private final String consumer;
        private final BiConsumer<List<StreamRecord>, Transaction> handler;
        private int batchSize = 100;
        private int pollTimeoutMs = 250;
        private long startAfterSequence = 0L;
        private Set<String> kinds = null;
        private Set<String> labels = null;
        private Set<String> edgeTypes = null;
        private Set<String> properties = null;
        private Set<String> ignoreProperties = null;
        private OnTrimmedPolicy onTrimmed = OnTrimmedPolicy.ERROR;
        private Consumer<Throwable> onError = null;

        private Builder(Database db, String consumer,
                        BiConsumer<List<StreamRecord>, Transaction> handler) {
            this.db = Objects.requireNonNull(db, "db must not be null");
            if (consumer == null || consumer.isEmpty()) {
                throw new IllegalArgumentException("consumer must be non-empty");
            }
            this.consumer = consumer;
            this.handler = Objects.requireNonNull(handler, "handler must not be null");
        }

        public Builder batchSize(int batchSize) {
            if (batchSize <= 0) {
                throw new IllegalArgumentException("batchSize must be positive");
            }
            this.batchSize = batchSize;
            return this;
        }

        public Builder pollTimeoutMs(int pollTimeoutMs) {
            if (pollTimeoutMs < 0) {
                throw new IllegalArgumentException("pollTimeoutMs must be non-negative");
            }
            this.pollTimeoutMs = pollTimeoutMs;
            return this;
        }

        public Builder startAfterSequence(long startAfterSequence) {
            if (startAfterSequence < 0) {
                throw new IllegalArgumentException("startAfterSequence must be non-negative");
            }
            this.startAfterSequence = startAfterSequence;
            return this;
        }

        public Builder kinds(Collection<String> kinds) {
            this.kinds = kinds == null ? null : Set.copyOf(kinds);
            return this;
        }

        public Builder labels(Collection<String> labels) {
            this.labels = labels == null ? null : Set.copyOf(labels);
            return this;
        }

        public Builder edgeTypes(Collection<String> edgeTypes) {
            this.edgeTypes = edgeTypes == null ? null : Set.copyOf(edgeTypes);
            return this;
        }

        public Builder properties(Collection<String> properties) {
            this.properties = properties == null ? null : Set.copyOf(properties);
            return this;
        }

        public Builder ignoreProperties(Collection<String> ignoreProperties) {
            this.ignoreProperties = ignoreProperties == null ? null : Set.copyOf(ignoreProperties);
            return this;
        }

        public Builder onTrimmed(OnTrimmedPolicy onTrimmed) {
            this.onTrimmed = Objects.requireNonNull(onTrimmed, "onTrimmed must not be null");
            return this;
        }

        public Builder onError(Consumer<Throwable> onError) {
            this.onError = onError;
            return this;
        }

        public ChangefeedWorker build() {
            return new ChangefeedWorker(this);
        }
    }
}
