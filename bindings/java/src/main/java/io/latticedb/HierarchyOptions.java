package io.latticedb;

/**
 * Options for incremental multi-level Leiden community hierarchy materialization
 * ({@link Database#refreshHierarchy(HierarchyOptions)}).
 */
public final class HierarchyOptions {
    private int levels = 0;
    private double baseResolution = 0.0;
    private double resolutionScale = 0.0;
    private String label;
    private String relationshipType;
    private int summaryMaxEntities = 0;
    private boolean incremental = true;

    public HierarchyOptions() {
    }

    public static HierarchyOptions defaults() {
        return new HierarchyOptions();
    }

    /** Number of Leiden hierarchy levels to build ({@code 0} = default {@code 2}, valid {@code 1..4}). */
    public int levels() {
        return levels;
    }

    public HierarchyOptions levels(int levels) {
        this.levels = levels;
        return this;
    }

    /** Base Leiden modularity resolution at level 0 ({@code 0.0} = default {@code 1.0}). */
    public double baseResolution() {
        return baseResolution;
    }

    public HierarchyOptions baseResolution(double baseResolution) {
        this.baseResolution = baseResolution;
        return this;
    }

    /** Multiplicative resolution decay per coarser level ({@code 0.0} = default {@code 0.35}). */
    public double resolutionScale() {
        return resolutionScale;
    }

    public HierarchyOptions resolutionScale(double resolutionScale) {
        this.resolutionScale = resolutionScale;
        return this;
    }

    /** Optional node label filter ({@code null} or {@code ""} includes all non-Community labels). */
    public String label() {
        return label;
    }

    public HierarchyOptions label(String label) {
        this.label = label;
        return this;
    }

    /** Optional relationship type filter ({@code null} or {@code ""} includes all relationship types). */
    public String relationshipType() {
        return relationshipType;
    }

    public HierarchyOptions relationshipType(String relationshipType) {
        this.relationshipType = relationshipType;
        return this;
    }

    /** Maximum top-PageRank entities included in synthesized extractive summaries ({@code 0} = default {@code 8}). */
    public int summaryMaxEntities() {
        return summaryMaxEntities;
    }

    public HierarchyOptions summaryMaxEntities(int summaryMaxEntities) {
        this.summaryMaxEntities = summaryMaxEntities;
        return this;
    }

    /** Whether unchanged communities are skipped via {@code __lattice_changes} (default {@code true}). */
    public boolean incremental() {
        return incremental;
    }

    public HierarchyOptions incremental(boolean incremental) {
        this.incremental = incremental;
        return this;
    }

    /** Inverse convenience accessor for {@link #incremental()}. */
    public boolean disableIncremental() {
        return !incremental;
    }

    public HierarchyOptions disableIncremental(boolean disableIncremental) {
        this.incremental = !disableIncremental;
        return this;
    }
}
