package io.latticedb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ForkTest {

    @Test
    void forkPreservesSnapshotAcrossDiskMutationsCloseAndReadOnly(@TempDir Path tempDir) {
        Path dbPath = tempDir.resolve("parent.lattice");
        Database forked;
        try (Database db = Database.open(dbPath.toString(), OpenOptions.defaults().create(true))) {
            db.write(tx -> {
                for (int i = 0; i < 20; i++) {
                    tx.createNode(List.of("Doc"), Map.of("ver", 1L, "idx", (long) i));
                }
                return null;
            });

            forked = db.fork();

            db.query("MATCH (d:Doc) SET d.ver = 2");
            db.checkpoint(CheckpointMode.TRUNCATE);
        }

        try (Database branch = forked; Database subBranch = branch.fork()) {
            branch.query("CREATE (:Doc {ver: 99, idx: 99})");
            QueryResult v1 = branch.query("MATCH (d:Doc) WHERE d.ver = 1 RETURN count(d) AS c");
            assertEquals(20L, ((Number) v1.rows().get(0).get("c")).longValue());

            QueryResult sub = subBranch.query("MATCH (d:Doc) RETURN count(d) AS c");
            assertEquals(20L, ((Number) sub.rows().get(0).get("c")).longValue());
        }

        try (Database ro = Database.open(dbPath.toString(), OpenOptions.defaults().readOnly(true));
             Database sandbox = ro.fork()) {
            sandbox.query("CREATE (:Doc {ver: 3, idx: 300})");
            assertEquals(21L, ((Number) sandbox.query("MATCH (d:Doc) RETURN count(d) AS c").rows().get(0).get("c")).longValue());
            assertEquals(20L, ((Number) ro.query("MATCH (d:Doc) RETURN count(d) AS c").rows().get(0).get("c")).longValue());
        }
    }
}
