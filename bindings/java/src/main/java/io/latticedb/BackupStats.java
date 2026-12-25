package io.latticedb;

/**
 * What an online hot backup did ({@code lattice_backup_stats}).
 *
 * @param bytesCopied  total size in bytes of the standalone destination file
 * @param pagesCopied  pages written to the destination file
 * @param pagesFlushed pages flushed while quiescing the source database
 * @param durationNs   how long the backup took, in nanoseconds
 */
public record BackupStats(long bytesCopied, int pagesCopied, int pagesFlushed,
                          long durationNs) {
}
