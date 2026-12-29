package io.latticedb;

import java.util.Arrays;
import java.util.HexFormat;

/**
 * Structural metadata inspected from an {@code LSD1} binary snapshot delta
 * via {@link Database#snapshotInspectDelta(byte[])}.
 */
public record SnapshotDeltaInfo(
        boolean isEncrypted,
        boolean isBootstrap,
        long headerSize,
        long blockSize,
        long baseBlocks,
        long targetBlocks,
        long changedBlocks,
        long unchangedBlocks,
        byte[] dbId,
        long deltaBytes,
        long targetFileBytes,
        long expectedTargetCrc32c,
        long deltaCrc32c,
        double savingsRatio) {

    public SnapshotDeltaInfo {
        dbId = dbId == null ? new byte[16] : dbId.clone();
    }

    @Override
    public byte[] dbId() {
        return dbId.clone();
    }

    /** Lowercase 32-character hexadecimal encoding of {@link #dbId()}. */
    public String dbIdHex() {
        return HexFormat.of().formatHex(dbId);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof SnapshotDeltaInfo that)) return false;
        return isEncrypted == that.isEncrypted
                && isBootstrap == that.isBootstrap
                && headerSize == that.headerSize
                && blockSize == that.blockSize
                && baseBlocks == that.baseBlocks
                && targetBlocks == that.targetBlocks
                && changedBlocks == that.changedBlocks
                && unchangedBlocks == that.unchangedBlocks
                && Arrays.equals(dbId, that.dbId)
                && deltaBytes == that.deltaBytes
                && targetFileBytes == that.targetFileBytes
                && expectedTargetCrc32c == that.expectedTargetCrc32c
                && deltaCrc32c == that.deltaCrc32c
                && Double.compare(savingsRatio, that.savingsRatio) == 0;
    }

    @Override
    public int hashCode() {
        int result = Boolean.hashCode(isEncrypted);
        result = 31 * result + Boolean.hashCode(isBootstrap);
        result = 31 * result + Long.hashCode(headerSize);
        result = 31 * result + Long.hashCode(blockSize);
        result = 31 * result + Long.hashCode(baseBlocks);
        result = 31 * result + Long.hashCode(targetBlocks);
        result = 31 * result + Long.hashCode(changedBlocks);
        result = 31 * result + Long.hashCode(unchangedBlocks);
        result = 31 * result + Arrays.hashCode(dbId);
        result = 31 * result + Long.hashCode(deltaBytes);
        result = 31 * result + Long.hashCode(targetFileBytes);
        result = 31 * result + Long.hashCode(expectedTargetCrc32c);
        result = 31 * result + Long.hashCode(deltaCrc32c);
        result = 31 * result + Double.hashCode(savingsRatio);
        return result;
    }

    @Override
    public String toString() {
        return "SnapshotDeltaInfo[isEncrypted=" + isEncrypted
                + ", isBootstrap=" + isBootstrap
                + ", headerSize=" + headerSize
                + ", blockSize=" + blockSize
                + ", baseBlocks=" + baseBlocks
                + ", targetBlocks=" + targetBlocks
                + ", changedBlocks=" + changedBlocks
                + ", unchangedBlocks=" + unchangedBlocks
                + ", dbId=" + dbIdHex()
                + ", deltaBytes=" + deltaBytes
                + ", targetFileBytes=" + targetFileBytes
                + ", expectedTargetCrc32c=" + expectedTargetCrc32c
                + ", deltaCrc32c=" + deltaCrc32c
                + ", savingsRatio=" + savingsRatio
                + "]";
    }
}
