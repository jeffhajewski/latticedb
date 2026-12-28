package io.latticedb;

/**
 * Result of resolving an entity surface form via {@link Database#resolveEntity} or {@link Transaction#resolveEntity}.
 */
public record ResolveEntityResult(
        boolean found,
        boolean created,
        long nodeId,
        EntityMatchKind matchKind,
        double confidence) {
}
