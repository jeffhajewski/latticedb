package io.latticedb;

/**
 * A node ranked by Forward-Push Local Personalized PageRank.
 */
public record PprNode(long nodeId, double score, int hop, boolean isSeed) {}
