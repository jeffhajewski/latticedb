package io.latticedb;

/**
 * Options for 4-tier semantic and lexical entity resolution ({@code exact/folded -> aliases -> fuzzy -> vector}).
 */
public final class ResolveEntityOptions {
    private String nameProperty = "name";
    private String aliasesProperty = "aliases";
    private String vectorProperty;
    private float[] queryVector;
    private boolean useLocalEmbed = false;
    private String embedModel;
    private int maxEditDistance = 2;
    private float maxVectorDistance = 0.15f;
    private boolean disableFuzzy = false;
    private boolean useHashEmbed = false;
    private Boolean createIfMissing;
    private Boolean recordAlias;

    public ResolveEntityOptions() {
    }

    public static ResolveEntityOptions defaults() {
        return new ResolveEntityOptions();
    }

    public String nameProperty() { return nameProperty; }
    public ResolveEntityOptions nameProperty(String nameProperty) {
        this.nameProperty = nameProperty == null ? "name" : nameProperty;
        return this;
    }

    public String aliasesProperty() { return aliasesProperty; }
    /** Pass {@code null} or {@code ""} to disable alias lookup/recording. */
    public ResolveEntityOptions aliasesProperty(String aliasesProperty) {
        this.aliasesProperty = aliasesProperty;
        return this;
    }

    public String vectorProperty() { return vectorProperty; }
    public ResolveEntityOptions vectorProperty(String vectorProperty) {
        this.vectorProperty = vectorProperty;
        return this;
    }

    public float[] queryVector() { return queryVector; }
    public ResolveEntityOptions queryVector(float[] queryVector) {
        this.queryVector = queryVector;
        return this;
    }

    public boolean useLocalEmbed() { return useLocalEmbed; }
    public ResolveEntityOptions useLocalEmbed(boolean useLocalEmbed) {
        this.useLocalEmbed = useLocalEmbed;
        return this;
    }

    public String embedModel() { return embedModel; }
    public ResolveEntityOptions embedModel(String embedModel) {
        this.embedModel = embedModel;
        if (embedModel != null && !embedModel.isEmpty()) {
            this.useLocalEmbed = true;
        }
        return this;
    }

    public int maxEditDistance() { return maxEditDistance; }
    public ResolveEntityOptions maxEditDistance(int maxEditDistance) {
        this.maxEditDistance = maxEditDistance;
        return this;
    }

    public float maxVectorDistance() { return maxVectorDistance; }
    public ResolveEntityOptions maxVectorDistance(float maxVectorDistance) {
        this.maxVectorDistance = maxVectorDistance;
        return this;
    }

    public boolean disableFuzzy() { return disableFuzzy; }
    public ResolveEntityOptions disableFuzzy(boolean disableFuzzy) {
        this.disableFuzzy = disableFuzzy;
        return this;
    }

    public boolean useHashEmbed() { return useHashEmbed; }
    public ResolveEntityOptions useHashEmbed(boolean useHashEmbed) {
        this.useHashEmbed = useHashEmbed;
        return this;
    }

    public Boolean createIfMissing() { return createIfMissing; }
    public ResolveEntityOptions createIfMissing(Boolean createIfMissing) {
        this.createIfMissing = createIfMissing;
        return this;
    }

    public Boolean recordAlias() { return recordAlias; }
    public ResolveEntityOptions recordAlias(Boolean recordAlias) {
        this.recordAlias = recordAlias;
        return this;
    }
}
