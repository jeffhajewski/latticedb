package io.latticedb;

/**
 * Result of an O(1) keyed node upsert via {@link Transaction#upsertNodeByKey}.
 */
public record UpsertNodeResult(long nodeId, boolean created) {
}
