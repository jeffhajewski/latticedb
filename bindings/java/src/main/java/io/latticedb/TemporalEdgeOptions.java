package io.latticedb;

import java.util.Map;
import java.util.Objects;

/**
 * Options for SQL:2011-style functional temporal relationship assertion and supersession
 * ({@code lattice_temporal_edge_options}).
 */
public final class TemporalEdgeOptions {
    private long sourceId;
    private long targetId;
    private String edgeType;
    private long validFromMs;
    private Map<String, Object> properties = Map.of();
    private boolean supersedeActive = true;
    private boolean coalesceSameTarget = true;
    private String validFromKey = "valid_from";
    private String validToKey = "valid_to";

    public TemporalEdgeOptions(long sourceId, long targetId, String edgeType, long validFromMs) {
        this.sourceId = sourceId;
        this.targetId = targetId;
        this.edgeType = Objects.requireNonNull(edgeType, "edgeType");
        this.validFromMs = validFromMs;
    }

    public static TemporalEdgeOptions of(long sourceId, long targetId, String edgeType, long validFromMs) {
        return new TemporalEdgeOptions(sourceId, targetId, edgeType, validFromMs);
    }

    public long sourceId() { return sourceId; }
    public TemporalEdgeOptions sourceId(long sourceId) {
        this.sourceId = sourceId;
        return this;
    }

    public long targetId() { return targetId; }
    public TemporalEdgeOptions targetId(long targetId) {
        this.targetId = targetId;
        return this;
    }

    public String edgeType() { return edgeType; }
    public TemporalEdgeOptions edgeType(String edgeType) {
        this.edgeType = Objects.requireNonNull(edgeType, "edgeType");
        return this;
    }

    public long validFromMs() { return validFromMs; }
    public TemporalEdgeOptions validFromMs(long validFromMs) {
        this.validFromMs = validFromMs;
        return this;
    }

    public Map<String, Object> properties() { return properties; }
    public TemporalEdgeOptions properties(Map<String, Object> properties) {
        this.properties = properties == null ? Map.of() : properties;
        return this;
    }

    public boolean supersedeActive() { return supersedeActive; }
    public TemporalEdgeOptions supersedeActive(boolean supersedeActive) {
        this.supersedeActive = supersedeActive;
        return this;
    }

    public boolean coalesceSameTarget() { return coalesceSameTarget; }
    public TemporalEdgeOptions coalesceSameTarget(boolean coalesceSameTarget) {
        this.coalesceSameTarget = coalesceSameTarget;
        return this;
    }

    public String validFromKey() { return validFromKey; }
    public TemporalEdgeOptions validFromKey(String validFromKey) {
        this.validFromKey = (validFromKey == null || validFromKey.isEmpty()) ? "valid_from" : validFromKey;
        return this;
    }

    public String validToKey() { return validToKey; }
    public TemporalEdgeOptions validToKey(String validToKey) {
        this.validToKey = (validToKey == null || validToKey.isEmpty()) ? "valid_to" : validToKey;
        return this;
    }
}
