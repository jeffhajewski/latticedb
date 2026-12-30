package io.latticedb;

/**
 * Compaction statistics returned by {@link Database#blobsGc()}.
 */
public record BlobsGcStats(long chunksCompacted, long bytesReclaimed) {
}
