package io.latticedb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class HierarchyAndSnapshotTest {

    @TempDir
    Path tempDir;

    @Test
    void hierarchyRefreshSetCommunitySummaryAndGlobalGraphRag() {
        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            // Empty graph refresh returns zero stats cleanly.
            HierarchyStats emptyStats = db.refreshHierarchy();
            assertEquals(0L, emptyStats.levelsBuilt());
            assertEquals(0L, emptyStats.communitiesCreated());
            assertEquals(0.0, emptyStats.modularity(), 1e-9);

            db.createNodeFtsIndex("Service", "name");
            db.createNodeFtsIndex("Service", "description");

            db.query(
                    "CREATE (a1:Service {name: 'AuthGateway', description: 'Handles OAuth2 login requests'}), "
                            + "(a2:Service {name: 'TokenIssuer', description: 'Signs rotating JWT access tokens'}), "
                            + "(a3:Service {name: 'SessionCache', description: 'Stores active Redis session tokens'}), "
                            + "(a4:Service {name: 'MfaVerifier', description: 'Verifies TOTP and WebAuthn factors'}), "
                            + "(p1:Service {name: 'PaymentRouter', description: 'Routes card authorization flows'}), "
                            + "(p2:Service {name: 'LedgerWriter', description: 'Appends double-entry accounting rows'}), "
                            + "(p3:Service {name: 'FraudScorer', description: 'Evaluates transaction risk signals'}), "
                            + "(p4:Service {name: 'SettlementWorker', description: 'Batches daily clearing payouts'}) "
                            + "CREATE (a1)-[:CALLS]->(a2), (a2)-[:CALLS]->(a1), "
                            + "(a1)-[:CALLS]->(a3), (a3)-[:CALLS]->(a2), "
                            + "(a1)-[:CALLS]->(a4), (a4)-[:CALLS]->(a2), "
                            + "(p1)-[:CALLS]->(p2), (p2)-[:CALLS]->(p1), "
                            + "(p1)-[:CALLS]->(p3), (p3)-[:CALLS]->(p2), "
                            + "(p2)-[:CALLS]->(p4), (p4)-[:CALLS]->(p1), "
                            + "(a1)-[:CALLS]->(p1)");

            HierarchyOptions opts = HierarchyOptions.defaults()
                    .levels(2)
                    .baseResolution(1.0)
                    .resolutionScale(0.35)
                    .label("Service")
                    .relationshipType("CALLS")
                    .summaryMaxEntities(6)
                    .incremental(true);
            assertEquals(2, opts.levels());
            assertEquals(1.0, opts.baseResolution());
            assertEquals(0.35, opts.resolutionScale());
            assertEquals("Service", opts.label());
            assertEquals("CALLS", opts.relationshipType());
            assertEquals(6, opts.summaryMaxEntities());
            assertTrue(opts.incremental());
            assertFalse(opts.disableIncremental());

            HierarchyStats stats1 = db.refreshHierarchy(opts);
            assertEquals(2L, stats1.levelsBuilt());
            assertTrue(stats1.communitiesCreated() >= 2L);
            assertTrue(stats1.modularity() > 0.0);

            List<Long> commIds = db.getNodesByLabel("Community");
            assertEquals(stats1.communitiesCreated(), commIds.size());

            // Read-only transaction must reject Transaction.setCommunitySummary with READ_ONLY.
            db.read(tx -> {
                LatticeException ex = assertThrows(LatticeException.class, () ->
                        tx.setCommunitySummary(commIds.get(0), "should fail"));
                assertEquals(ErrorCode.READ_ONLY, ex.getErrorCode());
                return null;
            });

            // Null summary must throw INVALID_ARG.
            LatticeException nullSumEx = assertThrows(LatticeException.class, () ->
                    db.setCommunitySummary(commIds.get(0), null));
            assertEquals(ErrorCode.INVALID_ARG, nullSumEx.getErrorCode());

            String paymentsTheme = "Global Payments & Financial Settlement Architecture: "
                    + "double-entry ledger integrity, fraud risk scoring, and clearing resilience.";
            String authTheme = "Global Identity & Session Security Subsystem: "
                    + "OAuth2 flows, JWT rotation, MFA challenges, and session revocation.";

            for (int i = 0; i < commIds.size(); i++) {
                long cid = commIds.get(i);
                String extSummary = db.read(tx ->
                        (String) tx.getProperty(cid, "extractive_summary").orElse(""));
                String theme = (extSummary.contains("PaymentRouter") || extSummary.contains("LedgerWriter"))
                        ? paymentsTheme
                        : authTheme;
                if (i % 2 == 0) {
                    db.setCommunitySummary(cid, theme);
                } else {
                    db.write(tx -> {
                        tx.setCommunitySummary(cid, theme);
                        return null;
                    });
                }
            }

            // Verify dirty=false and summarized_at is stamped on every Community node.
            db.read(tx -> {
                for (long cid : commIds) {
                    assertEquals(Boolean.FALSE, tx.getProperty(cid, "dirty").orElse(null));
                    assertTrue(tx.getProperty(cid, "summarized_at").isPresent());
                }
                return null;
            });

            // Incremental refresh with zero source changes must leave all communities unchanged.
            HierarchyStats stats2 = db.refreshHierarchy(opts);
            assertEquals(commIds.size(), stats2.communitiesUnchanged());
            assertEquals(0L, stats2.communitiesCreated());
            assertEquals(0L, stats2.communitiesUpdated());

            // Global GraphRAG retrieveContext surfaces custom :Community themes + bridged entities.
            ContextResult ctx = db.retrieveContext(new ContextOptions()
                    .query("financial settlement architecture clearing resilience")
                    .maxNodes(6)
                    .maxTokens(1200));
            assertTrue(ctx.text().startsWith("=== Global Community Themes ===\n"),
                    "Unexpected context text:\n" + ctx.text());
            assertTrue(ctx.text().contains("Global Payments & Financial Settlement Architecture"));
            assertFalse(ctx.nodes().isEmpty());

            // disableIncremental(true) forces recomputation of all communities.
            HierarchyStats forced = db.refreshHierarchy(
                    HierarchyOptions.defaults()
                            .levels(2)
                            .baseResolution(1.0)
                            .resolutionScale(0.35)
                            .label("Service")
                            .relationshipType("CALLS")
                            .disableIncremental(true));
            assertEquals(commIds.size(), forced.communitiesUpdated());
            assertEquals(0L, forced.communitiesUnchanged());

            // Reducing levels from 2 -> 1 removes L1 communities.
            HierarchyStats shrunk = db.refreshHierarchy(
                    HierarchyOptions.defaults()
                            .levels(1)
                            .baseResolution(1.0)
                            .label("Service")
                            .relationshipType("CALLS"));
            assertEquals(1L, shrunk.levelsBuilt());
            assertTrue(shrunk.communitiesRemoved() > 0L);
        }
    }

    @Test
    void snapshotDeltasPlaintextAndZeroKnowledgeEncryptedVault() throws Exception {
        // 1. Plaintext snapshot manifest / bootstrap diff / incremental diff / inspect / apply
        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            String pad = "baseline-page-payload-".repeat(12);
            db.write(tx -> {
                for (int i = 0; i < 40; i++) {
                    tx.createNode(List.of("Item"), Map.of("idx", (long) i, "body", pad));
                }
                return null;
            });

            byte[] v1Bytes = db.serialize();
            byte[] m1 = db.snapshotManifest();
            assertEquals("LSM1", new String(m1, 0, 4, StandardCharsets.UTF_8));
            byte[] m1FromBytes = Database.snapshotManifestBytes(v1Bytes);
            assertArrayEquals(m1, m1FromBytes);

            byte[] bootDelta = db.snapshotDiff();
            byte[] bootDeltaFromBytes = Database.snapshotDiffBytes(v1Bytes);
            assertArrayEquals(bootDelta, bootDeltaFromBytes);

            SnapshotDeltaInfo bootInfo = Database.snapshotInspectDelta(bootDelta);
            assertFalse(bootInfo.isEncrypted());
            assertTrue(bootInfo.isBootstrap());
            assertEquals(0L, bootInfo.baseBlocks());
            assertTrue(bootInfo.targetBlocks() > 0L);
            assertEquals(bootInfo.targetBlocks(), bootInfo.changedBlocks());
            assertEquals(32, bootInfo.dbIdHex().length());
            assertEquals(v1Bytes.length, bootInfo.targetFileBytes());
            assertEquals(bootInfo, Database.snapshotInspectDelta(bootDeltaFromBytes));

            byte[] bootApplied = Database.snapshotApplyBytes(null, bootDelta);
            assertArrayEquals(v1Bytes, bootApplied);

            // Mutate one node and compute an incremental LSD1 delta against m1.
            db.query("CREATE (:AddedInV2 {tag: 'java-delta-v2'})");
            byte[] v2Bytes = db.serialize();
            byte[] incDelta = db.snapshotDiff(m1);
            byte[] incDeltaFromBytes = Database.snapshotDiffBytes(v2Bytes, m1);
            assertArrayEquals(incDelta, incDeltaFromBytes);

            SnapshotDeltaInfo incInfo = Database.snapshotInspectDelta(incDelta);
            assertFalse(incInfo.isEncrypted());
            assertFalse(incInfo.isBootstrap());
            assertTrue(incInfo.changedBlocks() > 0L);
            assertTrue(incInfo.changedBlocks() < incInfo.targetBlocks());
            assertTrue(incInfo.unchangedBlocks() > 0L);
            assertArrayEquals(bootInfo.dbId(), incInfo.dbId());
            assertTrue(incInfo.savingsRatio() > 0.0);

            byte[] patchedV2 = Database.snapshotApplyBytes(v1Bytes, incDelta);
            assertArrayEquals(v2Bytes, patchedV2);

            try (Database restored = Database.deserialize(patchedV2)) {
                QueryResult qr = restored.query("MATCH (a:AddedInV2) RETURN a.tag AS tag");
                assertEquals(1, qr.rows().size());
                assertEquals("java-delta-v2", qr.rows().get(0).get("tag"));
            }
        }

        // 2. Zero-knowledge encrypted LENC vault snapshot manifest / diff / inspect / apply
        Path vaultPath = tempDir.resolve("vault.ltdb");
        Path restoredVaultPath = tempDir.resolve("vault_restored.ltdb");
        String vaultKey = "java-zero-knowledge-snapshot-key";
        String secretV1 = "JAVA_CONFIDENTIAL_V1_PAYLOAD";
        String secretV2 = "JAVA_CONFIDENTIAL_V2_PAYLOAD";

        byte[] encM1;
        byte[] encV1Bytes;
        byte[] encDelta;
        byte[] encV2Bytes;

        try (Database encDb = Database.open(vaultPath,
                OpenOptions.defaults().create(true).encryptionKey(vaultKey))) {
            String encPad = "encrypted-block-fill-".repeat(12);
            encDb.write(tx -> {
                for (int i = 0; i < 35; i++) {
                    tx.createNode(List.of("VaultRecord"),
                            Map.of("seq", (long) i, "secret", secretV1, "pad", encPad));
                }
                return null;
            });

            encM1 = encDb.snapshotManifest();
            encV1Bytes = Files.readAllBytes(vaultPath);
            assertEquals("LENC", new String(encV1Bytes, 0, 4, StandardCharsets.UTF_8));
            assertFalse(new String(encV1Bytes, StandardCharsets.ISO_8859_1).contains(secretV1));

            byte[] encM1KeyFree = Database.snapshotManifestBytes(encV1Bytes);
            assertArrayEquals(encM1, encM1KeyFree);

            encDb.query("CREATE (:VaultV2 {secret: $s})", Map.of("s", secretV2));
            encDelta = encDb.snapshotDiff(encM1);
            // Capture quiesced LENC file bytes immediately after snapshotDiff (before close() writes a fresh AEAD nonce).
            encV2Bytes = Files.readAllBytes(vaultPath);
        }

        String deltaAscii = new String(encDelta, StandardCharsets.ISO_8859_1);
        assertFalse(deltaAscii.contains(secretV1));
        assertFalse(deltaAscii.contains(secretV2));

        byte[] encDeltaKeyFree = Database.snapshotDiffBytes(encV2Bytes, encM1);
        assertArrayEquals(encDelta, encDeltaKeyFree);

        SnapshotDeltaInfo encInfo = Database.snapshotInspectDelta(encDelta);
        assertTrue(encInfo.isEncrypted());
        assertFalse(encInfo.isBootstrap());
        assertTrue(encInfo.headerSize() > 0L);
        assertTrue(encInfo.changedBlocks() > 0L);
        assertTrue(encInfo.changedBlocks() < encInfo.targetBlocks());

        // Apply delta onto raw LENC v1 ciphertext without any encryption key!
        byte[] encPatched = Database.snapshotApplyBytes(encV1Bytes, encDelta);
        assertArrayEquals(encV2Bytes, encPatched);

        // Tampered delta CRC32C must throw CHECKSUM.
        byte[] tampered = Arrays.copyOf(encDelta, encDelta.length);
        tampered[tampered.length - 1] ^= (byte) 0xFF;
        LatticeException checksumEx = assertThrows(LatticeException.class, () ->
                Database.snapshotApplyBytes(encV1Bytes, tampered));
        assertEquals(ErrorCode.CHECKSUM, checksumEx.getErrorCode());

        Files.write(restoredVaultPath, encPatched);
        try (Database reopened = Database.open(restoredVaultPath,
                OpenOptions.defaults().readOnly(true).encryptionKey(vaultKey))) {
            QueryResult qr = reopened.query("MATCH (v:VaultV2) RETURN v.secret AS secret");
            assertEquals(1, qr.rows().size());
            assertEquals(secretV2, qr.rows().get(0).get("secret"));
        }
    }
}
