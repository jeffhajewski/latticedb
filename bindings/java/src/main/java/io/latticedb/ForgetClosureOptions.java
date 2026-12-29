package io.latticedb;

import java.util.List;
import java.util.Objects;

/**
 * Options for transitive provenance cascade invalidation ({@link Transaction#forgetClosure}).
 */
public final class ForgetClosureOptions {
    private ForgetMode mode = ForgetMode.TOMBSTONE;
    private List<String> childEdgeTypes = null;
    private List<String> provenanceEdgeTypes = null;
    private String preserveProperty = null;
    private List<String> removeLabels = List.of();
    private Long timestampMs = null;

    public ForgetClosureOptions() {
    }

    public static ForgetClosureOptions defaults() {
        return new ForgetClosureOptions();
    }

    public static ForgetClosureOptions of(ForgetMode mode) {
        return new ForgetClosureOptions().mode(mode);
    }

    public ForgetMode mode() { return mode; }
    public ForgetClosureOptions mode(ForgetMode mode) {
        this.mode = Objects.requireNonNull(mode, "mode");
        return this;
    }

    /**
     * Outgoing child containment edge types to follow from root nodes.
     * {@code null} (the default) uses the engine default ({@code HAS_CHUNK}).
     */
    public List<String> childEdgeTypes() { return childEdgeTypes; }
    public ForgetClosureOptions childEdgeTypes(List<String> childEdgeTypes) {
        this.childEdgeTypes = childEdgeTypes == null ? null : List.copyOf(childEdgeTypes);
        return this;
    }

    /**
     * Incoming provenance edge types to follow transitively.
     * {@code null} (the default) uses the engine defaults
     * ({@code EVIDENCED_BY}, {@code DERIVED_FROM}, {@code COMPILED_FROM}).
     */
    public List<String> provenanceEdgeTypes() { return provenanceEdgeTypes; }
    public ForgetClosureOptions provenanceEdgeTypes(List<String> provenanceEdgeTypes) {
        this.provenanceEdgeTypes = provenanceEdgeTypes == null ? null : List.copyOf(provenanceEdgeTypes);
        return this;
    }

    /** Optional identifier property key to preserve on tombstoned nodes. */
    public String preserveProperty() { return preserveProperty; }
    public ForgetClosureOptions preserveProperty(String preserveProperty) {
        this.preserveProperty = preserveProperty;
        return this;
    }

    /** Optional labels to strip from tombstoned nodes. */
    public List<String> removeLabels() { return removeLabels; }
    public ForgetClosureOptions removeLabels(List<String> removeLabels) {
        this.removeLabels = removeLabels == null ? List.of() : List.copyOf(removeLabels);
        return this;
    }

    /** Optional deletion timestamp ({@code deleted_at}) recorded on tombstoned nodes. */
    public Long timestampMs() { return timestampMs; }
    public ForgetClosureOptions timestampMs(Long timestampMs) {
        this.timestampMs = timestampMs;
        return this;
    }
}
