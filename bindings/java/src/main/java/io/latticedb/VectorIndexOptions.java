package io.latticedb;

/** Options for {@link Database#createNodeVectorIndex}. */
public final class VectorIndexOptions {
    private VectorMetric metric = VectorMetric.COSINE;
    private int m = 16;
    private int efConstruction = 200;

    private VectorIndexOptions() {
    }

    public static VectorIndexOptions defaults() {
        return new VectorIndexOptions();
    }

    /** Distance metric (default {@link VectorMetric#COSINE}). */
    public VectorIndexOptions metric(VectorMetric metric) {
        this.metric = metric;
        return this;
    }

    /** HNSW connections per node, 2..32 (default 16). */
    public VectorIndexOptions m(int m) {
        this.m = m;
        return this;
    }

    /** HNSW candidate list size while building, 1..4096 (default 200). */
    public VectorIndexOptions efConstruction(int efConstruction) {
        this.efConstruction = efConstruction;
        return this;
    }

    VectorMetric metric() { return metric; }
    int m() { return m; }
    int efConstruction() { return efConstruction; }
}
