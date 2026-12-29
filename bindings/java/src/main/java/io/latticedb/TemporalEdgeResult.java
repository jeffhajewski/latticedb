package io.latticedb;

/**
 * Result of asserting a temporal relationship via {@link Transaction#assertTemporalEdge}.
 */
public record TemporalEdgeResult(long edgeId, long supersededCount) {
}
