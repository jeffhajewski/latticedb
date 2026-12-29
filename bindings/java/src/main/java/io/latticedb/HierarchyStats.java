package io.latticedb;

/**
 * Execution summary returned by {@link Database#refreshHierarchy}.
 */
public record HierarchyStats(
        long levelsBuilt,
        long communitiesCreated,
        long communitiesUpdated,
        long communitiesUnchanged,
        long communitiesRemoved,
        double modularity) {
}
