package io.latticedb;

/**
 * Summary of entity mutations applied by {@link Database#mergeFork(Database)}
 * ({@code lattice_merge_stats}).
 *
 * @param nodesAdded    nodes created in the fork and merged into the target
 * @param nodesModified pre-fork nodes whose labels or properties changed
 * @param nodesDeleted  pre-fork nodes deleted in the fork
 * @param edgesAdded    relationships created in the fork and merged into the target
 * @param edgesModified pre-fork relationships whose properties changed
 * @param edgesDeleted  pre-fork relationships deleted in the fork
 */
public record MergeStats(
        long nodesAdded,
        long nodesModified,
        long nodesDeleted,
        long edgesAdded,
        long edgesModified,
        long edgesDeleted) {
}
