package io.latticedb;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Declarative property-to-vector auto-embedding pipeline built on {@link ChangefeedWorker}.
 *
 * <p>Watches a node {@code label} and one or more text {@code sourceProperties},
 * automatically computing embeddings and storing them into {@code vectorProperty}
 * while passing {@code ignoreProperties=[vectorProperty]} to prevent feedback loops.</p>
 */
public final class AutoEmbedder implements AutoCloseable {

    @FunctionalInterface
    public interface Embedder {
        float[] embed(String text);
    }

    private final Database db;
    private final String label;
    private final List<String> sourceProperties;
    private final Set<String> sourceSet;
    private final String vectorProperty;
    private final Embedder embedder;
    private final String separator;
    private final ChangefeedWorker worker;
    private final AtomicLong embeddedCount = new AtomicLong(0L);

    private AutoEmbedder(Builder b) {
        this.db = b.db;
        this.label = b.label;
        this.sourceProperties = List.copyOf(b.sourceProperties);
        this.sourceSet = new HashSet<>(b.sourceProperties);
        this.vectorProperty = b.vectorProperty;
        this.separator = b.separator;

        int dims = b.dimensions;
        this.embedder = b.embedder != null ? b.embedder : text -> Embedding.hashEmbed(text, dims);

        if (b.ensureIndex && !db.hasNodeVectorIndex(label, vectorProperty)) {
            db.createNodeVectorIndex(label, vectorProperty, dims, b.indexOptions);
        }

        String consumerName = b.consumer != null
                ? b.consumer
                : "__auto_embed:" + label + ":" + vectorProperty;

        ChangefeedWorker.Builder wb = ChangefeedWorker.builder(db, consumerName, this::handleEvents)
                .batchSize(b.batchSize)
                .pollTimeoutMs(b.pollTimeoutMs)
                .kinds(List.of("node.property_set", "node.property_remove", "node.label_add", "node.label_remove"))
                .labels(List.of(label))
                .ignoreProperties(List.of(vectorProperty))
                .onTrimmed(b.onTrimmed);
        if (b.onError != null) {
            wb.onError(b.onError);
        }
        this.worker = wb.build();
    }

    public static Builder builder(Database db, String label, String sourceProperty, int dimensions) {
        return new Builder(db, label, List.of(sourceProperty), dimensions);
    }

    public static Builder builder(Database db, String label, Collection<String> sourceProperties, int dimensions) {
        return new Builder(db, label, sourceProperties, dimensions);
    }

    public static Builder builderLocal(Database db, String label, String sourceProperty,
                                       Embedding.LocalEmbedder localEmbedder) {
        Objects.requireNonNull(localEmbedder, "localEmbedder");
        return new Builder(db, label, List.of(sourceProperty), localEmbedder.dimensions())
                .localEmbedder(localEmbedder);
    }

    public static Builder builderLocal(Database db, String label, Collection<String> sourceProperties,
                                       Embedding.LocalEmbedder localEmbedder) {
        Objects.requireNonNull(localEmbedder, "localEmbedder");
        return new Builder(db, label, sourceProperties, localEmbedder.dimensions())
                .localEmbedder(localEmbedder);
    }

    public String consumer() { return worker.consumer(); }
    public boolean isRunning() { return worker.isRunning(); }
    public Optional<Throwable> lastError() { return worker.lastError(); }
    public long embeddedCount() { return embeddedCount.get(); }

    /**
     * Embeds existing nodes carrying {@code label} that lack {@code vectorProperty}
     * (or all matching nodes with non-empty text when {@code force} is true).
     */
    public int backfill(boolean force) {
        return db.write(tx -> {
            int updated = 0;
            List<Long> ids = tx.getNodesByLabel(label);
            for (long nodeId : ids) {
                if (!force && tx.getVector(nodeId, vectorProperty).isPresent()) {
                    continue;
                }
                String text = extractText(tx, nodeId);
                if (!text.isEmpty()) {
                    tx.setVector(nodeId, vectorProperty, computeVector(text));
                    updated++;
                }
            }
            return updated;
        });
    }

    public int backfill() {
        return backfill(false);
    }

    public int step() { return worker.step(); }
    public int step(int timeoutMs) { return worker.step(timeoutMs); }
    public int drain() { return worker.drain(); }
    public int drain(int maxBatches) { return worker.drain(maxBatches); }
    public void start() { worker.start(); }
    public void stop() { worker.stop(); }
    public void stop(long joinTimeoutMs) { worker.stop(joinTimeoutMs); }

    @Override
    public void close() {
        stop();
    }

    private float[] computeVector(String text) {
        float[] vec = embedder.embed(text);
        embeddedCount.incrementAndGet();
        return vec;
    }

    private String extractText(Transaction tx, long nodeId) {
        List<String> parts = new ArrayList<>(sourceProperties.size());
        for (String prop : sourceProperties) {
            Optional<Object> val = tx.getProperty(nodeId, prop);
            if (val.isPresent() && val.get() instanceof String s) {
                String trimmed = s.trim();
                if (!trimmed.isEmpty()) {
                    parts.add(trimmed);
                }
            }
        }
        return String.join(separator, parts);
    }

    private void handleEvents(List<StreamRecord> events, Transaction tx) {
        Set<Long> candidates = new LinkedHashSet<>();
        for (StreamRecord ev : events) {
            if (!(ev.payload() instanceof Map<?, ?> map)) {
                continue;
            }
            String kind = ev.kind();
            if ("node.property_set".equals(kind) || "node.property_remove".equals(kind)) {
                Object key = map.get("key");
                if (!(key instanceof String keyStr) || !sourceSet.contains(keyStr)) {
                    continue;
                }
            }
            Object rawId = map.get("node_id");
            if (rawId instanceof Number n) {
                candidates.add(n.longValue());
            }
        }

        for (long nodeId : candidates) {
            Optional<Node> maybeNode = tx.getNode(nodeId);
            if (maybeNode.isEmpty()) {
                continue;
            }
            Node node = maybeNode.get();
            if (!node.labels().contains(label)) {
                removeVectorQuietly(tx, nodeId);
                continue;
            }
            String text = extractText(tx, nodeId);
            if (!text.isEmpty()) {
                tx.setVector(nodeId, vectorProperty, computeVector(text));
            } else {
                removeVectorQuietly(tx, nodeId);
            }
        }
    }

    private void removeVectorQuietly(Transaction tx, long nodeId) {
        try {
            tx.removeVector(nodeId, vectorProperty);
        } catch (LatticeException e) {
            if (e.getErrorCode() != ErrorCode.NOT_FOUND && e.getErrorCode() != ErrorCode.UNSUPPORTED) {
                throw e;
            }
        }
    }

    public static final class Builder {
        private final Database db;
        private final String label;
        private final List<String> sourceProperties;
        private final int dimensions;
        private String vectorProperty = "embedding";
        private Embedder embedder;
        private VectorIndexOptions indexOptions;
        private boolean ensureIndex = true;
        private String separator = "\n\n";
        private String consumer;
        private int batchSize = 100;
        private int pollTimeoutMs = 250;
        private ChangefeedWorker.OnTrimmedPolicy onTrimmed = ChangefeedWorker.OnTrimmedPolicy.ERROR;
        private Consumer<Throwable> onError;

        private Builder(Database db, String label, Collection<String> sourceProperties, int dimensions) {
            this.db = Objects.requireNonNull(db, "db");
            if (label == null || label.isEmpty()) {
                throw new IllegalArgumentException("label must not be empty");
            }
            Objects.requireNonNull(sourceProperties, "sourceProperties");
            List<String> cleaned = new ArrayList<>();
            for (String p : sourceProperties) {
                if (p != null && !p.isEmpty()) cleaned.add(p);
            }
            if (cleaned.isEmpty()) {
                throw new IllegalArgumentException("sourceProperties must contain at least one property");
            }
            if (dimensions <= 0) {
                throw new IllegalArgumentException("dimensions must be positive");
            }
            this.label = label;
            this.sourceProperties = cleaned;
            this.dimensions = dimensions;
        }

        public Builder vectorProperty(String vectorProperty) {
            if (vectorProperty == null || vectorProperty.isEmpty()) {
                throw new IllegalArgumentException("vectorProperty must not be empty");
            }
            this.vectorProperty = vectorProperty;
            return this;
        }

        public Builder embedder(Embedder embedder) {
            this.embedder = embedder;
            return this;
        }

        public Builder embeddingClient(Embedding.Client client) {
            Objects.requireNonNull(client, "client");
            this.embedder = client::embed;
            return this;
        }

        public Builder localEmbedder(Embedding.LocalEmbedder localEmbedder) {
            Objects.requireNonNull(localEmbedder, "localEmbedder");
            this.embedder = localEmbedder;
            return this;
        }

        public Builder indexOptions(VectorIndexOptions indexOptions) {
            this.indexOptions = indexOptions;
            return this;
        }

        public Builder ensureIndex(boolean ensureIndex) {
            this.ensureIndex = ensureIndex;
            return this;
        }

        public Builder separator(String separator) {
            this.separator = Objects.requireNonNull(separator, "separator");
            return this;
        }

        public Builder consumer(String consumer) {
            this.consumer = consumer;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder pollTimeoutMs(int pollTimeoutMs) {
            this.pollTimeoutMs = pollTimeoutMs;
            return this;
        }

        public Builder onTrimmed(ChangefeedWorker.OnTrimmedPolicy onTrimmed) {
            this.onTrimmed = Objects.requireNonNull(onTrimmed, "onTrimmed");
            return this;
        }

        public Builder onError(Consumer<Throwable> onError) {
            this.onError = onError;
            return this;
        }

        public AutoEmbedder build() {
            return new AutoEmbedder(this);
        }
    }
}
