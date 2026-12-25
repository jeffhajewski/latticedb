package io.latticedb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class BackupTest {
    @TempDir
    Path dir;

    private static void assertCode(ErrorCode code, Runnable action) {
        LatticeException ex = assertThrows(LatticeException.class, action::run);
        assertEquals(code, ex.getErrorCode());
    }

    @Test
    void onlineBackupAllowsActiveReadTxnAndPreservesScopedVectorsAndFts() {
        Path src = dir.resolve("source.ltdb");
        Path dst = dir.resolve("backup.ltdb");

        try (Database db = Database.open(src.toString(), OpenOptions.defaults().create(true))) {
            db.setAutoCheckpoint(0, 0);
            db.createNodeFtsIndex("Doc", "body");
            db.createNodeVectorIndex("Doc", "emb", 4,
                    VectorIndexOptions.defaults().metric(VectorMetric.COSINE));

            for (int i = 0; i < 20; i++) {
                final int seq = i;
                db.write(tx -> {
                    Node n = tx.createNode(List.of("Doc"),
                            Map.of("seq", (long) seq, "body", "online backup document " + seq));
                    tx.setVector(n.id(), "emb",
                            new float[]{(seq % 5) + 1.0f, 0.5f, 0.25f, 0.125f});
                    return null;
                });
            }

            // Active write transaction rejects backup with LOCK_TIMEOUT.
            try (Transaction ignored = db.beginWrite()) {
                assertCode(ErrorCode.LOCK_TIMEOUT, () -> db.backup(dst));
            }

            // Invalid / same-path destination fails with INVALID_ARG.
            assertCode(ErrorCode.INVALID_ARG, () -> db.backup(""));
            assertCode(ErrorCode.INVALID_ARG, () -> db.backup(src));

            // Active read-only transaction does NOT block backup.
            BackupStats stats;
            try (Transaction ro = db.beginRead()) {
                assertEquals(20, ro.getNodesByLabel("Doc").size());
                stats = db.backup(dst);
            }

            assertTrue(stats.bytesCopied() > 0);
            assertTrue(stats.pagesCopied() > 0);
            assertTrue(stats.durationNs() >= 0);

            // Post-backup mutation stays out of the snapshot.
            db.write(tx -> tx.createNode(List.of("Doc"), Map.of("seq", 999L)));
        }

        assertTrue(Files.exists(dst));
        assertFalse(Files.exists(Path.of(dst + "-wal")));

        try (Database restored = Database.open(dst.toString(), OpenOptions.defaults())) {
            assertEquals(20, restored.getNodesByLabel("Doc").size());
            assertTrue(restored.hasNodeVectorIndex("Doc", "emb"));
            assertEquals(5, restored.vectorSearch("Doc", "emb",
                    new float[]{1.0f, 0.5f, 0.25f, 0.125f},
                    VectorSearchOptions.defaults().k(5)).size());
            assertEquals(10, restored.ftsSearch("Doc", "body", "backup",
                    FTSSearchOptions.defaults().limit(10)).size());
        }
    }
}
