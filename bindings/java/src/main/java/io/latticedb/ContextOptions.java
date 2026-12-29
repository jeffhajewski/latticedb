package io.latticedb;

/**
 * Options for one-call hybrid GraphRAG context retrieval ({@code lattice_context_options_v4}).
 */
public final class ContextOptions {
    private String query;
    private float[] queryVector;
    private long[] seeds;
    private String ftsLabel;
    private String ftsProperty;
    private String vectorLabel;
    private String vectorProperty;
    private boolean useHashEmbed = false;
    private double damping = 0.85;
    private double epsilon = 1e-4;
    private int maxHops = 2;
    private int maxNodes = 25;
    private int maxTokens = 2000;
    private boolean penalizeHubs = true;
    private boolean activeOnly = false;
    private Long asOfMs;
    private long recencyHalfLifeMs = 0;
    private Long referenceTimeMs;
    private String recencyProperty;
    private String importanceProperty;
    private double importanceWeight = 0.0;
    private boolean useLocalEmbed = false;
    private String embedModel;
    private boolean useLocalRerank = false;
    private String rerankModel;
    private String rerankProperty;
    private Long windowStartMs;
    private Long windowEndMs;
    private boolean windowStrict = false;
    private String filterProperty;
    private Object filterValue;

    public ContextOptions() {}

    public String query() { return query; }
    public ContextOptions query(String query) { this.query = query; return this; }

    public float[] queryVector() { return queryVector; }
    public ContextOptions queryVector(float[] queryVector) { this.queryVector = queryVector; return this; }

    public long[] seeds() { return seeds; }
    public ContextOptions seeds(long... seeds) { this.seeds = seeds; return this; }

    public String ftsLabel() { return ftsLabel; }
    public ContextOptions ftsLabel(String ftsLabel) { this.ftsLabel = ftsLabel; return this; }

    public String ftsProperty() { return ftsProperty; }
    public ContextOptions ftsProperty(String ftsProperty) { this.ftsProperty = ftsProperty; return this; }

    public String vectorLabel() { return vectorLabel; }
    public ContextOptions vectorLabel(String vectorLabel) { this.vectorLabel = vectorLabel; return this; }

    public String vectorProperty() { return vectorProperty; }
    public ContextOptions vectorProperty(String vectorProperty) { this.vectorProperty = vectorProperty; return this; }

    public boolean useHashEmbed() { return useHashEmbed; }
    public ContextOptions useHashEmbed(boolean useHashEmbed) { this.useHashEmbed = useHashEmbed; return this; }

    public double damping() { return damping; }
    public ContextOptions damping(double damping) { this.damping = damping; return this; }

    public double epsilon() { return epsilon; }
    public ContextOptions epsilon(double epsilon) { this.epsilon = epsilon; return this; }

    public int maxHops() { return maxHops; }
    public ContextOptions maxHops(int maxHops) { this.maxHops = maxHops; return this; }

    public int maxNodes() { return maxNodes; }
    public ContextOptions maxNodes(int maxNodes) { this.maxNodes = maxNodes; return this; }

    public int maxTokens() { return maxTokens; }
    public ContextOptions maxTokens(int maxTokens) { this.maxTokens = maxTokens; return this; }

    public boolean penalizeHubs() { return penalizeHubs; }
    public ContextOptions penalizeHubs(boolean penalizeHubs) { this.penalizeHubs = penalizeHubs; return this; }

    public boolean activeOnly() { return activeOnly; }
    public ContextOptions activeOnly(boolean activeOnly) { this.activeOnly = activeOnly; return this; }

    public Long asOfMs() { return asOfMs; }
    public ContextOptions asOfMs(Long asOfMs) { this.asOfMs = asOfMs; return this; }

    public long recencyHalfLifeMs() { return recencyHalfLifeMs; }
    public ContextOptions recencyHalfLifeMs(long recencyHalfLifeMs) {
        this.recencyHalfLifeMs = recencyHalfLifeMs;
        return this;
    }

    public Long referenceTimeMs() { return referenceTimeMs; }
    public ContextOptions referenceTimeMs(Long referenceTimeMs) {
        this.referenceTimeMs = referenceTimeMs;
        return this;
    }

    public String recencyProperty() { return recencyProperty; }
    public ContextOptions recencyProperty(String recencyProperty) {
        this.recencyProperty = recencyProperty;
        return this;
    }

    public String importanceProperty() { return importanceProperty; }
    public ContextOptions importanceProperty(String importanceProperty) {
        this.importanceProperty = importanceProperty;
        return this;
    }

    public double importanceWeight() { return importanceWeight; }
    public ContextOptions importanceWeight(double importanceWeight) {
        this.importanceWeight = importanceWeight;
        return this;
    }

    public boolean useLocalEmbed() { return useLocalEmbed; }
    public ContextOptions useLocalEmbed(boolean useLocalEmbed) {
        this.useLocalEmbed = useLocalEmbed;
        return this;
    }

    public String embedModel() { return embedModel; }
    public ContextOptions embedModel(String embedModel) {
        this.embedModel = embedModel;
        if (embedModel != null && !embedModel.isEmpty()) {
            this.useLocalEmbed = true;
        }
        return this;
    }

    public boolean useLocalRerank() { return useLocalRerank; }
    public ContextOptions useLocalRerank(boolean useLocalRerank) {
        this.useLocalRerank = useLocalRerank;
        return this;
    }

    public String rerankModel() { return rerankModel; }
    public ContextOptions rerankModel(String rerankModel) {
        this.rerankModel = rerankModel;
        if (rerankModel != null && !rerankModel.isEmpty()) {
            this.useLocalRerank = true;
        }
        return this;
    }

    public String rerankProperty() { return rerankProperty; }
    public ContextOptions rerankProperty(String rerankProperty) {
        this.rerankProperty = rerankProperty;
        return this;
    }

    public Long windowStartMs() { return windowStartMs; }
    public ContextOptions windowStartMs(Long windowStartMs) {
        this.windowStartMs = windowStartMs;
        return this;
    }

    public Long windowEndMs() { return windowEndMs; }
    public ContextOptions windowEndMs(Long windowEndMs) {
        this.windowEndMs = windowEndMs;
        return this;
    }

    public boolean windowStrict() { return windowStrict; }
    public ContextOptions windowStrict(boolean windowStrict) {
        this.windowStrict = windowStrict;
        return this;
    }

    /** Pushes {@code property == value} pre-filtering into seed retrieval and PPR traversal. */
    public ContextOptions filter(String property, Object value) {
        this.filterProperty = property;
        this.filterValue = value;
        return this;
    }

    public String filterProperty() { return filterProperty; }
    public ContextOptions filterProperty(String filterProperty) {
        this.filterProperty = filterProperty;
        return this;
    }

    public Object filterValue() { return filterValue; }
    public ContextOptions filterValue(Object filterValue) {
        this.filterValue = filterValue;
        return this;
    }
}
