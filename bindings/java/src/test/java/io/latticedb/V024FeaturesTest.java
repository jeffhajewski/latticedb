package io.latticedb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class V024FeaturesTest {

    @TempDir
    Path tempDir;

    /**
     * Child-process helper entry point used by {@link #encryptedVaultEnvVarFallback()}
     * to verify real {@code LATTICE_ENCRYPTION_KEY} environment variable resolution.
     */
    public static void main(String[] args) {
        String vaultPath = args[0];
        String token = args[1];
        try (Database memDb = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            memDb.write(tx -> tx.createNode(List.of("MemCheck")));
        }
        try (Database db = Database.open(vaultPath, OpenOptions.defaults().create(true))) {
            db.write(tx -> tx.createNode(List.of("EnvSecret"), Map.of("token", token)));
        }
    }

    @Test
    void encryptedVaultRoundTripWrongKeyAndBackup() throws Exception {
        Path vaultPath = tempDir.resolve("vault.ltdb");
        Path backupPath = tempDir.resolve("vault_backup.ltdb");
        String key = "java-xchacha20-poly1305-passphrase";
        String secretPayload = "JAVA_TOP_SECRET_PAYLOAD_0240";

        OpenOptions openOpts = OpenOptions.defaults().create(true).encryptionKey(key);
        assertEquals(key, openOpts.encryptionKey());
        assertNotEquals(OpenOptions.defaults().create(true), openOpts);

        // Empty encryption key is rejected with INVALID_ARG
        LatticeException emptyKeyEx = assertThrows(LatticeException.class, () ->
                Database.open(tempDir.resolve("empty_key.ltdb"),
                        OpenOptions.defaults().create(true).encryptionKey("")).close());
        assertEquals(ErrorCode.INVALID_ARG, emptyKeyEx.getErrorCode());

        long createdId;
        try (Database db = Database.open(vaultPath, openOpts)) {
            createdId = db.write(tx -> tx.createNode(
                    List.of("SecretNote"), Map.of("body", secretPayload)).id());
            BackupStats stats = db.backup(backupPath);
            assertTrue(stats.bytesCopied() > 0);
        }

        byte[] rawVault = Files.readAllBytes(vaultPath);
        assertEquals("LENC", new String(rawVault, 0, 4, StandardCharsets.UTF_8));
        String rawVaultAscii = new String(rawVault, StandardCharsets.ISO_8859_1);
        assertFalse(rawVaultAscii.contains("LTDB"));
        assertFalse(rawVaultAscii.contains(secretPayload));

        byte[] rawBackup = Files.readAllBytes(backupPath);
        assertEquals("LENC", new String(rawBackup, 0, 4, StandardCharsets.UTF_8));
        assertFalse(Arrays.equals(
                Arrays.copyOfRange(rawVault, 8, 24),
                Arrays.copyOfRange(rawBackup, 8, 24)),
                "encrypted backup must generate a distinct 16-byte random salt");
        String rawBackupAscii = new String(rawBackup, StandardCharsets.ISO_8859_1);
        assertFalse(rawBackupAscii.contains("LTDB"));
        assertFalse(rawBackupAscii.contains(secretPayload));

        // Opening without key or with wrong key throws LatticeException(CORRUPTION)
        LatticeException noKeyEx = assertThrows(LatticeException.class, () ->
                Database.open(vaultPath).close());
        assertEquals(ErrorCode.CORRUPTION, noKeyEx.getErrorCode());

        LatticeException wrongKeyEx = assertThrows(LatticeException.class, () ->
                Database.open(vaultPath, OpenOptions.defaults().encryptionKey("wrong-vault-key")).close());
        assertEquals(ErrorCode.CORRUPTION, wrongKeyEx.getErrorCode());

        // Reopen both primary and backup with the right key
        for (Path target : List.of(vaultPath, backupPath)) {
            try (Database db = Database.open(target, OpenOptions.defaults().encryptionKey(key))) {
                QueryResult qr = db.query("MATCH (n:SecretNote) RETURN id(n) AS id, n.body AS body");
                assertEquals(1, qr.rows().size());
                assertEquals(createdId, ((Number) qr.rows().get(0).get("id")).longValue());
                assertEquals(secretPayload, qr.rows().get(0).get("body"));
            }
        }
    }

    @Test
    void encryptedVaultEnvVarFallback() throws Exception {
        String javaBin = ProcessHandle.current().info().command()
                .orElse(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        Path envVaultPath = tempDir.resolve("env_vault.ltdb");
        String token = "ENV_VAULT_SECRET_7781";
        String envKey = "env-shared-vault-key-0240";

        List<String> cmd = new ArrayList<>();
        cmd.add(javaBin);
        String nativeDir = System.getProperty("latticedb.native.dir");
        if (nativeDir != null && !nativeDir.isEmpty()) {
            cmd.add("-Dlatticedb.native.dir=" + nativeDir);
        }
        cmd.add("-cp");
        cmd.add(System.getProperty("java.class.path"));
        cmd.add(V024FeaturesTest.class.getName());
        cmd.add(envVaultPath.toString());
        cmd.add(token);

        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.environment().put("LATTICE_ENCRYPTION_KEY", envKey);
        pb.redirectErrorStream(true);
        Process proc = pb.start();
        String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, proc.waitFor(), "Child JVM failed: " + output);

        byte[] raw = Files.readAllBytes(envVaultPath);
        assertEquals("LENC", new String(raw, 0, 4, StandardCharsets.UTF_8));
        assertFalse(new String(raw, StandardCharsets.ISO_8859_1).contains(token));

        LatticeException unauth = assertThrows(LatticeException.class, () ->
                Database.open(envVaultPath).close());
        assertEquals(ErrorCode.CORRUPTION, unauth.getErrorCode());

        try (Database db = Database.open(envVaultPath, OpenOptions.defaults().encryptionKey(envKey))) {
            QueryResult qr = db.query("MATCH (n:EnvSecret) RETURN n.token AS token");
            assertEquals(1, qr.rows().size());
            assertEquals(token, qr.rows().get(0).get("token"));
        }
    }

    @Test
    void upsertNodeByKeyAndHasVector() {
        try (Database db = Database.open(":memory:",
                OpenOptions.defaults().create(true).enableVectors(true).vectorDimensions(4))) {
            db.createNodeVectorIndex("Entity", "scoped_vec", 3,
                    VectorIndexOptions.defaults().metric(VectorMetric.COSINE));

            // Refuses unindexed (Entity, ext_id) upsert rather than scanning O(N)
            db.write(tx -> {
                LatticeException ex = assertThrows(LatticeException.class, () ->
                        tx.upsertNodeByKey("Entity", "ext_id", "e-1", Map.of("name", "Alice")));
                assertEquals(ErrorCode.UNSUPPORTED, ex.getErrorCode());
                return null;
            });

            db.createNodePropertyIndex("Entity", "ext_id");

            long nodeId = db.write(tx -> {
                UpsertNodeResult first = tx.upsertNodeByKey(
                        "Entity", "ext_id", "e-1",
                        Map.of("name", "Alice", "draft", "tmp", "version", 1L));
                assertTrue(first.created());

                Map<String, Object> updateProps = new LinkedHashMap<>();
                updateProps.put("name", "Alice Smith");
                updateProps.put("draft", null); // removes property
                updateProps.put("version", 2L);

                UpsertNodeResult second = tx.upsertNodeByKey(
                        "Entity", "ext_id", "e-1", updateProps);
                assertFalse(second.created());
                assertEquals(first.nodeId(), second.nodeId());

                assertFalse(tx.hasVector(first.nodeId()));
                assertFalse(tx.hasVector(first.nodeId(), "embedding"));
                assertFalse(tx.hasVector(first.nodeId(), "scoped_vec"));

                tx.setVector(first.nodeId(), "embedding", new float[]{1.0f, 0.0f, 0.0f, 0.0f});
                tx.setVector(first.nodeId(), "scoped_vec", new float[]{0.0f, 1.0f, 0.0f});

                assertTrue(tx.hasVector(first.nodeId()));
                assertTrue(tx.hasVector(first.nodeId(), "embedding"));
                assertTrue(tx.hasVector(first.nodeId(), "scoped_vec"));

                LatticeException missing = assertThrows(LatticeException.class, () ->
                        tx.hasVector(999_999L));
                assertEquals(ErrorCode.NOT_FOUND, missing.getErrorCode());

                return first.nodeId();
            });

            db.write(tx -> {
                Node node = tx.getNode(nodeId).orElseThrow();
                assertEquals("e-1", node.properties().get("ext_id"));
                assertEquals("Alice Smith", node.properties().get("name"));
                assertEquals(2L, node.properties().get("version"));
                assertFalse(node.properties().containsKey("draft"));

                tx.removeVector(nodeId, "embedding");
                tx.removeVector(nodeId, "scoped_vec");
                assertFalse(tx.hasVector(nodeId));
                assertFalse(tx.hasVector(nodeId, "scoped_vec"));
                return null;
            });
        }
    }

    @Test
    void assertTemporalEdgeAndCypherAsOf() {
        long t1 = 1_700_000_000_000L;
        long t2 = 1_710_000_000_000L;

        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            db.write(tx -> {
                Node alice = tx.createNode(List.of("Person"), Map.of("name", "Alice"));
                Node stripe = tx.createNode(List.of("Company"), Map.of("name", "Stripe"));
                Node anthropic = tx.createNode(List.of("Company"), Map.of("name", "Anthropic"));

                TemporalEdgeResult r1 = tx.assertTemporalEdge(
                        TemporalEdgeOptions.of(alice.id(), stripe.id(), "WORKS_AT", t1)
                                .properties(Map.of("role", "Engineer")));
                assertEquals(0L, r1.supersededCount());

                TemporalEdgeResult r2 = tx.assertTemporalEdge(
                        TemporalEdgeOptions.of(alice.id(), anthropic.id(), "WORKS_AT", t2)
                                .properties(Map.of("role", "Researcher")));
                assertEquals(1L, r2.supersededCount());
                assertNotEquals(r1.edgeId(), r2.edgeId());

                // Same-target coalescing updates properties in place on the active edge
                TemporalEdgeResult r3 = tx.assertTemporalEdge(
                        TemporalEdgeOptions.of(alice.id(), anthropic.id(), "WORKS_AT", t2 + 1000L)
                                .properties(Map.of("role", "Staff Researcher"))
                                .supersedeActive(true)
                                .coalesceSameTarget(true)
                                .validFromKey("valid_from")
                                .validToKey("valid_to"));
                assertEquals(0L, r3.supersededCount());
                assertEquals(r2.edgeId(), r3.edgeId());
                return null;
            });

            String cypher = "MATCH (p:Person)-[r:WORKS_AT]->(c:Company) AS OF $ts "
                    + "RETURN c.name AS company, r.role AS role";

            QueryResult atT1 = db.query(cypher, Map.of("ts", t1 + 50L));
            assertEquals(1, atT1.rows().size());
            assertEquals("Stripe", atT1.rows().get(0).get("company"));
            assertEquals("Engineer", atT1.rows().get(0).get("role"));

            QueryResult atT2 = db.query(cypher, Map.of("ts", t2));
            assertEquals(1, atT2.rows().size());
            assertEquals("Anthropic", atT2.rows().get(0).get("company"));
            assertEquals("Staff Researcher", atT2.rows().get(0).get("role"));
        }
    }

    @Test
    void forgetClosureTombstoneAndHardDelete() {
        for (ForgetMode mode : List.of(ForgetMode.TOMBSTONE, ForgetMode.HARD_DELETE)) {
            try (Database db = Database.open(":memory:",
                    OpenOptions.defaults().create(true).enableVectors(true).vectorDimensions(4))) {
                db.createNodeFtsIndex("Doc", "text");
                long deletedAt = 1_750_000_000_000L;

                long[] ids = db.write(tx -> {
                    Node msg = tx.createNode(List.of("Doc"),
                            Map.of("qid", "m-1", "text", "secret codename zephyr"));
                    Node chunk = tx.createNode(List.of("Doc"),
                            Map.of("qid", "ch-1", "text", "zephyr chunk detail"));
                    Node claim = tx.createNode(List.of("Doc"),
                            Map.of("qid", "cl-1", "text", "claim derived from zephyr"));
                    Node summary = tx.createNode(List.of("Doc"),
                            Map.of("qid", "s-1", "text", "summary compiling zephyr"));
                    Node live = tx.createNode(List.of("Doc"),
                            Map.of("qid", "live-1", "text", "public documentation"));

                    tx.setVector(msg.id(), "embedding", new float[]{1.0f, 0.0f, 0.0f, 0.0f});
                    tx.setVector(chunk.id(), "embedding", new float[]{0.98f, 0.05f, 0.0f, 0.0f});
                    tx.setVector(claim.id(), "embedding", new float[]{0.95f, 0.1f, 0.0f, 0.0f});
                    tx.setVector(summary.id(), "embedding", new float[]{0.92f, 0.15f, 0.0f, 0.0f});
                    tx.setVector(live.id(), "embedding", new float[]{0.0f, 0.0f, 1.0f, 0.0f});

                    tx.createEdge(msg.id(), chunk.id(), "HAS_CHUNK");
                    tx.createEdge(claim.id(), msg.id(), "EVIDENCED_BY");
                    tx.createEdge(summary.id(), claim.id(), "DERIVED_FROM");

                    ForgetClosureStats stats = tx.forgetClosure(
                            List.of(msg.id()),
                            ForgetClosureOptions.of(mode)
                                    .preserveProperty("qid")
                                    .timestampMs(deletedAt));
                    assertEquals(1L, stats.rootsProcessed());
                    assertEquals(3L, stats.derivedAffected());
                    return new long[]{summary.id(), live.id()};
                });

                long summaryId = ids[0];
                long liveId = ids[1];

                assertTrue(db.ftsSearch("Doc", "text", "zephyr", FTSSearchOptions.defaults()).isEmpty());
                List<VectorSearchResult> vecHits = db.vectorSearch(
                        new float[]{1.0f, 0.0f, 0.0f, 0.0f}, VectorSearchOptions.defaults().k(10));
                assertEquals(1, vecHits.size());
                assertEquals(liveId, vecHits.get(0).nodeId());

                db.read(tx -> {
                    Optional<Node> summaryNode = tx.getNode(summaryId);
                    if (mode == ForgetMode.HARD_DELETE) {
                        assertTrue(summaryNode.isEmpty());
                    } else {
                        assertTrue(summaryNode.isPresent());
                        Map<String, Object> props = summaryNode.get().properties();
                        assertEquals("s-1", props.get("qid"));
                        assertEquals(Boolean.TRUE, props.get("deleted"));
                        assertEquals(deletedAt, props.get("deleted_at"));
                        assertFalse(props.containsKey("text"));
                    }
                    return null;
                });
            }
        }
    }

    @Test
    void preFilteredSearchAndRetrieveContextV4WindowAndFilter() {
        try (Database db = Database.open(":memory:",
                OpenOptions.defaults().create(true).enableVectors(true).vectorDimensions(4))) {
            db.createNodeFtsIndex("Memory", "text");
            db.createNodeVectorIndex("Memory", "emb", 4,
                    VectorIndexOptions.defaults().metric(VectorMetric.COSINE));
            db.createNodePropertyIndex("Memory", "tenant_id");

            List<Long> tenantBIds = db.write(tx -> {
                float[] aVec = new float[]{1.0f, 0.0f, 0.0f, 0.0f};
                for (int i = 0; i < 250; i++) {
                    Node n = tx.createNode(List.of("Memory"), Map.of(
                            "tenant_id", "A",
                            "text", "nebula billing pipeline nebula billing pipeline",
                            "valid_from", 1_000L,
                            "valid_to", 2_000L));
                    tx.setVector(n.id(), "embedding", aVec);
                    tx.setVector(n.id(), "emb", aVec);
                }

                float[] bVec = new float[]{0.82f, 0.57f, 0.0f, 0.0f};
                Node b0 = tx.createNode(List.of("Memory"), Map.of(
                        "tenant_id", "B",
                        "text", "nebula billing milestone 0",
                        "valid_from", 5_000L,
                        "valid_to", 6_000L));
                tx.setVector(b0.id(), "embedding", bVec);
                tx.setVector(b0.id(), "emb", bVec);

                Node b1 = tx.createNode(List.of("Memory"), Map.of(
                        "tenant_id", "B",
                        "text", "nebula billing milestone 1",
                        "valid_from", 8_000L,
                        "valid_to", 9_000L));
                tx.setVector(b1.id(), "embedding", bVec);
                tx.setVector(b1.id(), "emb", bVec);

                return List.of(b0.id(), b1.id());
            });

            Set<Long> expectedB = Set.copyOf(tenantBIds);
            float[] qVec = new float[]{1.0f, 0.0f, 0.0f, 0.0f};

            // Scoped filtered vector search (Database)
            List<VectorSearchResult> scopedVecHits = db.vectorSearchFiltered(
                    "Memory", "emb", qVec, 5, 64, "tenant_id", "B");
            assertEquals(expectedB, scopedVecHits.stream()
                    .map(VectorSearchResult::nodeId).collect(Collectors.toSet()));

            // Global filtered vector search accepting null and ""
            List<VectorSearchResult> globalNullHits = db.vectorSearchFiltered(
                    null, null, qVec, 5, 0, "tenant_id", "B");
            assertEquals(expectedB, globalNullHits.stream()
                    .map(VectorSearchResult::nodeId).collect(Collectors.toSet()));

            List<VectorSearchResult> globalEmptyHits = db.vectorSearchFiltered(
                    "", "", qVec, 5, 0, "tenant_id", "B");
            assertEquals(expectedB, globalEmptyHits.stream()
                    .map(VectorSearchResult::nodeId).collect(Collectors.toSet()));

            // Filtered FTS search (Database)
            List<FTSSearchResult> ftsHits = db.ftsSearchFiltered(
                    "Memory", "text", "nebula billing", 5, "tenant_id", "B");
            assertEquals(expectedB, ftsHits.stream()
                    .map(FTSSearchResult::nodeId).collect(Collectors.toSet()));

            // Transaction-scoped filtered vector, FTS, and retrieveContext v4
            db.read(tx -> {
                List<VectorSearchResult> txVecHits = tx.vectorSearchFiltered(
                        "Memory", "emb", qVec, 5, 64, "tenant_id", "B");
                assertEquals(expectedB, txVecHits.stream()
                        .map(VectorSearchResult::nodeId).collect(Collectors.toSet()));

                List<FTSSearchResult> txFtsHits = tx.ftsSearchFiltered(
                        "Memory", "text", "nebula billing", 5, "tenant_id", "B");
                assertEquals(expectedB, txFtsHits.stream()
                        .map(FTSSearchResult::nodeId).collect(Collectors.toSet()));

                ContextResult txCtx = tx.retrieveContext(new ContextOptions()
                        .query("nebula billing")
                        .queryVector(qVec)
                        .vectorLabel("Memory")
                        .vectorProperty("emb")
                        .maxNodes(5)
                        .filter("tenant_id", "B"));
                assertEquals(expectedB, txCtx.nodes().stream()
                        .map(ContextResult.Entity::id).collect(Collectors.toSet()));
                return null;
            });

            // Database retrieveContext v4 with filter + strict numeric temporal window [4800, 6200]
            ContextOptions winOpts = new ContextOptions()
                    .query("unrelated query phrase")
                    .windowStartMs(4_800L)
                    .windowEndMs(6_200L)
                    .windowStrict(true)
                    .filter("tenant_id", "B");
            assertEquals(4_800L, winOpts.windowStartMs());
            assertEquals(6_200L, winOpts.windowEndMs());
            assertTrue(winOpts.windowStrict());
            assertEquals("tenant_id", winOpts.filterProperty());
            assertEquals("B", winOpts.filterValue());

            ContextResult winCtx = db.retrieveContext(winOpts);
            assertEquals(List.of(tenantBIds.get(0)),
                    winCtx.nodes().stream().map(ContextResult.Entity::id).toList());
        }
    }

    @Test
    void csrGraphAnalyticsPageRankAndLeiden() {
        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            db.query(
                    "CREATE (hub:Paper {name: 'FoundationalPaper'}), "
                            + "(mid:Paper {name: 'SurveyPaper'}), "
                            + "(p1:Paper {name: 'App1'}), "
                            + "(p2:Paper {name: 'App2'}), "
                            + "(p3:Paper {name: 'App3'}), "
                            + "(l1:Paper {name: 'FollowUp1'}) "
                            + "CREATE (mid)-[:CITES]->(hub), "
                            + "(p1)-[:CITES]->(hub), "
                            + "(p2)-[:CITES]->(hub), "
                            + "(p3)-[:CITES]->(hub), "
                            + "(l1)-[:CITES]->(mid)");

            QueryResult pr = db.query(
                    "CALL algo.pageRank({damping: 0.85, maxIterations: 50, tolerance: 0.000001}) "
                            + "YIELD node, nodeId, score, rank "
                            + "RETURN node.name AS name, score, rank ORDER BY rank ASC");
            assertEquals(6, pr.rows().size());
            assertEquals("FoundationalPaper", pr.rows().get(0).get("name"));
            assertEquals(1L, ((Number) pr.rows().get(0).get("rank")).longValue());
            assertEquals("SurveyPaper", pr.rows().get(1).get("name"));
            double totalScore = pr.rows().stream()
                    .mapToDouble(r -> ((Number) r.get("score")).doubleValue())
                    .sum();
            assertEquals(1.0, totalScore, 1e-5);
        }

        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            db.query(
                    "CREATE (a1:Concept {name: 'ML_1'}), "
                            + "(a2:Concept {name: 'ML_2'}), "
                            + "(a3:Concept {name: 'ML_3'}), "
                            + "(a4:Concept {name: 'ML_4'}), "
                            + "(b1:Concept {name: 'DB_1'}), "
                            + "(b2:Concept {name: 'DB_2'}), "
                            + "(b3:Concept {name: 'DB_3'}), "
                            + "(b4:Concept {name: 'DB_4'}) "
                            + "CREATE (a1)-[:CO_OCCURS]->(a2), (a1)-[:CO_OCCURS]->(a3), (a1)-[:CO_OCCURS]->(a4), "
                            + "(a2)-[:CO_OCCURS]->(a3), (a2)-[:CO_OCCURS]->(a4), (a3)-[:CO_OCCURS]->(a4), "
                            + "(b1)-[:CO_OCCURS]->(b2), (b1)-[:CO_OCCURS]->(b3), (b1)-[:CO_OCCURS]->(b4), "
                            + "(b2)-[:CO_OCCURS]->(b3), (b2)-[:CO_OCCURS]->(b4), (b3)-[:CO_OCCURS]->(b4), "
                            + "(a1)-[:CO_OCCURS]->(b1)");

            QueryResult leiden = db.query(
                    "CALL algo.leiden({resolution: 1.0}) "
                            + "YIELD node, nodeId, communityId, communitySize, modularity "
                            + "RETURN node.name AS name, communityId, communitySize, modularity");
            assertEquals(8, leiden.rows().size());

            Long mlCid = null;
            Long dbCid = null;
            for (Map<String, Object> row : leiden.rows()) {
                String name = (String) row.get("name");
                long cid = ((Number) row.get("communityId")).longValue();
                long csize = ((Number) row.get("communitySize")).longValue();
                double mod = ((Number) row.get("modularity")).doubleValue();
                assertEquals(4L, csize);
                assertTrue(mod > 0.3, "Expected positive barbell modularity > 0.3, got " + mod);
                if (name.startsWith("ML_")) {
                    if (mlCid == null) mlCid = cid;
                    assertEquals(mlCid.longValue(), cid);
                } else {
                    if (dbCid == null) dbCid = cid;
                    assertEquals(dbCid.longValue(), cid);
                }
            }
            assertNotNull(mlCid);
            assertNotNull(dbCid);
            assertNotEquals(mlCid, dbCid);
        }
    }
}
