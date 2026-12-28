package io.latticedb;

/**
 * Execution summary returned by {@link Database#indexDirectory}.
 */
public record IndexStats(
        long filesScanned,
        long filesAdded,
        long filesUpdated,
        long filesUnchanged,
        long filesDeleted,
        long filesSkipped,
        long sectionsCreated,
        long symbolsCreated,
        long linksCreated,
        long embeddingsComputed,
        long durationNs) {
}
