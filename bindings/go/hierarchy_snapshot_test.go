package latticedb_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	latticedb "github.com/jeffhajewski/latticedb/bindings/go"
)

func TestHierarchyRefreshSummaryAndGlobalGraphRAG(t *testing.T) {
	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	// Empty graph refresh returns zero stats cleanly.
	emptyStats, err := db.RefreshHierarchy(nil)
	if err != nil {
		t.Fatalf("RefreshHierarchy(nil) on empty graph failed: %v", err)
	}
	if emptyStats.LevelsBuilt != 0 || emptyStats.CommunitiesCreated != 0 {
		t.Fatalf("expected empty hierarchy stats on empty graph, got %+v", emptyStats)
	}

	if err := db.CreateNodeFTSIndex("Service", "name"); err != nil {
		t.Fatalf("CreateNodeFTSIndex(name) failed: %v", err)
	}
	if err := db.CreateNodeFTSIndex("Service", "description"); err != nil {
		t.Fatalf("CreateNodeFTSIndex(description) failed: %v", err)
	}

	// Build two distinct service clusters (Auth vs Payments) with internal subclusters.
	setupCypher := `
		CREATE (a1:Service {name: 'AuthGateway', description: 'Handles OAuth2 login requests'}),
		       (a2:Service {name: 'TokenIssuer', description: 'Signs rotating JWT access tokens'}),
		       (a3:Service {name: 'SessionCache', description: 'Stores active Redis session tokens'}),
		       (a4:Service {name: 'MfaVerifier', description: 'Verifies TOTP and WebAuthn factors'}),
		       (p1:Service {name: 'PaymentRouter', description: 'Routes card authorization flows'}),
		       (p2:Service {name: 'LedgerWriter', description: 'Appends double-entry accounting rows'}),
		       (p3:Service {name: 'FraudScorer', description: 'Evaluates transaction risk signals'}),
		       (p4:Service {name: 'SettlementWorker', description: 'Batches daily clearing payouts'}),
		       (a1)-[:CALLS]->(a2), (a2)-[:CALLS]->(a1),
		       (a1)-[:CALLS]->(a3), (a3)-[:CALLS]->(a2),
		       (a1)-[:CALLS]->(a4), (a4)-[:CALLS]->(a2),
		       (p1)-[:CALLS]->(p2), (p2)-[:CALLS]->(p1),
		       (p1)-[:CALLS]->(p3), (p3)-[:CALLS]->(p2),
		       (p2)-[:CALLS]->(p4), (p4)-[:CALLS]->(p1),
		       (a1)-[:CALLS]->(p1)
	`
	if _, err := db.Query(setupCypher, nil); err != nil {
		t.Fatalf("setup graph failed: %v", err)
	}

	stats1, err := db.RefreshHierarchy(&latticedb.HierarchyOptions{
		Levels:             2,
		BaseResolution:     1.0,
		ResolutionScale:    0.35,
		Label:              "Service",
		RelationshipType:   "CALLS",
		SummaryMaxEntities: 6,
	})
	if err != nil {
		t.Fatalf("RefreshHierarchy failed: %v", err)
	}
	if stats1.LevelsBuilt != 2 || stats1.CommunitiesCreated < 2 {
		t.Fatalf("expected 2 levels and >=2 communities created, got %+v", stats1)
	}
	if stats1.Modularity <= 0 {
		t.Fatalf("expected positive modularity, got %+v", stats1)
	}

	commIDs, err := db.GetNodesByLabel("Community")
	if err != nil {
		t.Fatalf("GetNodesByLabel(Community) failed: %v", err)
	}
	if len(commIDs) != int(stats1.CommunitiesCreated) {
		t.Fatalf("expected %d Community nodes, got %d", stats1.CommunitiesCreated, len(commIDs))
	}

	const paymentsTheme = "Global Payments & Financial Settlement Architecture: double-entry ledger integrity, fraud risk scoring, and clearing resilience."
	const authTheme = "Global Identity & Session Security Subsystem: OAuth2 flows, JWT rotation, MFA challenges, and session revocation."

	// Read-only transaction must reject tx.SetCommunitySummary with ErrReadOnlyTx.
	err = db.View(func(tx *latticedb.Tx) error {
		sumErr := tx.SetCommunitySummary(commIDs[0], "should fail")
		if !errors.Is(sumErr, latticedb.ErrReadOnlyTx) {
			t.Fatalf("expected ErrReadOnlyTx, got %v", sumErr)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("View check failed: %v", err)
	}

	// Attach custom summaries via both DB.SetCommunitySummary and Tx.SetCommunitySummary.
	for i, cid := range commIDs {
		var extSummary string
		err := db.View(func(tx *latticedb.Tx) error {
			val, ok, propErr := tx.GetProperty(cid, "extractive_summary")
			if propErr != nil {
				return propErr
			}
			if ok {
				extSummary, _ = val.(string)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("read extractive_summary failed: %v", err)
		}

		summaryText := authTheme
		if strings.Contains(extSummary, "PaymentRouter") || strings.Contains(extSummary, "LedgerWriter") {
			summaryText = paymentsTheme
		}
		if i%2 == 0 {
			if err := db.SetCommunitySummary(cid, summaryText); err != nil {
				t.Fatalf("db.SetCommunitySummary(%d) failed: %v", cid, err)
			}
		} else {
			err := db.Update(func(tx *latticedb.Tx) error {
				return tx.SetCommunitySummary(cid, summaryText)
			})
			if err != nil {
				t.Fatalf("tx.SetCommunitySummary(%d) failed: %v", cid, err)
			}
		}
	}

	// Verify dirty flag was cleared and summarized_at was stamped on every Community node.
	err = db.View(func(tx *latticedb.Tx) error {
		for _, cid := range commIDs {
			dirtyVal, ok, err := tx.GetProperty(cid, "dirty")
			if err != nil {
				return err
			}
			if !ok || dirtyVal != false {
				t.Fatalf("expected dirty=false on community %d, got %v (ok=%v)", cid, dirtyVal, ok)
			}
			if _, hasTS, err := tx.GetProperty(cid, "summarized_at"); err != nil || !hasTS {
				t.Fatalf("expected summarized_at stamped on community %d (hasTS=%v err=%v)", cid, hasTS, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("View community properties failed: %v", err)
	}

	// Incremental refresh with zero source changes must skip all communities.
	stats2, err := db.RefreshHierarchy(&latticedb.HierarchyOptions{
		Levels:           2,
		BaseResolution:   1.0,
		ResolutionScale:  0.35,
		Label:            "Service",
		RelationshipType: "CALLS",
	})
	if err != nil {
		t.Fatalf("incremental RefreshHierarchy failed: %v", err)
	}
	if stats2.CommunitiesUnchanged != uint32(len(commIDs)) || stats2.CommunitiesCreated != 0 || stats2.CommunitiesUpdated != 0 {
		t.Fatalf("expected all %d communities unchanged, got %+v", len(commIDs), stats2)
	}

	// Global GraphRAG RetrieveContext blends custom :Community themes with supporting entities.
	ctxRes, err := db.RetrieveContext(latticedb.ContextOptions{
		Query:     "financial settlement architecture clearing resilience",
		MaxNodes:  6,
		MaxTokens: 1200,
	})
	if err != nil {
		t.Fatalf("RetrieveContext failed: %v", err)
	}
	if !strings.HasPrefix(ctxRes.Text, "=== Global Community Themes ===\n") {
		t.Fatalf("expected Global Community Themes header in context text, got:\n%s", ctxRes.Text)
	}
	if !strings.Contains(ctxRes.Text, "Global Payments & Financial Settlement Architecture") {
		t.Fatalf("expected custom community summary in context text, got:\n%s", ctxRes.Text)
	}
	if len(ctxRes.Nodes) == 0 {
		t.Fatalf("expected supporting local entities bridged from global community")
	}

	// DisableIncremental forces recomputation of all communities.
	forcedStats, err := db.RefreshHierarchy(&latticedb.HierarchyOptions{
		Levels:             2,
		BaseResolution:     1.0,
		ResolutionScale:    0.35,
		Label:              "Service",
		RelationshipType:   "CALLS",
		DisableIncremental: true,
	})
	if err != nil {
		t.Fatalf("forced RefreshHierarchy failed: %v", err)
	}
	if forcedStats.CommunitiesUpdated != uint32(len(commIDs)) || forcedStats.CommunitiesUnchanged != 0 {
		t.Fatalf("expected forced update of %d communities, got %+v", len(commIDs), forcedStats)
	}

	// Shrinking levels from 2 -> 1 removes L1 communities.
	shrunkStats, err := db.RefreshHierarchy(&latticedb.HierarchyOptions{
		Levels:           1,
		BaseResolution:   1.0,
		Label:            "Service",
		RelationshipType: "CALLS",
	})
	if err != nil {
		t.Fatalf("shrunk RefreshHierarchy failed: %v", err)
	}
	if shrunkStats.LevelsBuilt != 1 || shrunkStats.CommunitiesRemoved == 0 {
		t.Fatalf("expected LevelsBuilt=1 and CommunitiesRemoved>0, got %+v", shrunkStats)
	}
}

func TestSnapshotManifestDiffInspectApplyPlaintextAndEncryptedVault(t *testing.T) {
	// 1. Plaintext snapshot manifest / bootstrap diff / incremental diff / inspect / apply
	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open(:memory:) failed: %v", err)
	}
	defer db.Close()

	err = db.Update(func(tx *latticedb.Tx) error {
		for i := 0; i < 40; i++ {
			if _, err := tx.CreateNode(latticedb.CreateNodeOptions{
				Labels: []string{"Item"},
				Properties: map[string]latticedb.Value{
					"idx":  int64(i),
					"body": strings.Repeat("baseline-page-payload-", 12),
				},
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed baseline failed: %v", err)
	}

	v1Bytes, err := db.Serialize()
	if err != nil {
		t.Fatalf("Serialize v1 failed: %v", err)
	}
	m1, err := db.SnapshotManifest()
	if err != nil {
		t.Fatalf("db.SnapshotManifest failed: %v", err)
	}
	if !bytes.HasPrefix(m1, []byte("LSM1")) {
		t.Fatalf("expected LSM1 magic on manifest")
	}
	m1FromBytes, err := latticedb.SnapshotManifestBytes(v1Bytes)
	if err != nil {
		t.Fatalf("SnapshotManifestBytes failed: %v", err)
	}
	if !bytes.Equal(m1, m1FromBytes) {
		t.Fatalf("expected db.SnapshotManifest() and SnapshotManifestBytes(v1Bytes) to match")
	}

	// Bootstrap delta (nil baseManifest) reconstructs v1Bytes from nil baseBytes.
	bootDelta, err := db.SnapshotDiff(nil)
	if err != nil {
		t.Fatalf("db.SnapshotDiff(nil) failed: %v", err)
	}
	bootDeltaFromBytes, err := latticedb.SnapshotDiffBytes(v1Bytes, nil)
	if err != nil {
		t.Fatalf("SnapshotDiffBytes(v1Bytes, nil) failed: %v", err)
	}
	if !bytes.Equal(bootDelta, bootDeltaFromBytes) {
		t.Fatalf("expected bootstrap delta from DB and bytes to match")
	}
	bootInfo, err := latticedb.SnapshotInspectDelta(bootDelta)
	if err != nil {
		t.Fatalf("SnapshotInspectDelta(bootDelta) failed: %v", err)
	}
	if bootInfo.IsEncrypted || !bootInfo.IsBootstrap || bootInfo.BaseBlocks != 0 || bootInfo.ChangedBlocks != bootInfo.TargetBlocks {
		t.Fatalf("unexpected bootstrap delta info: %+v", bootInfo)
	}
	if len(bootInfo.DBIDHex()) != 32 || bootInfo.TargetFileBytes != uint64(len(v1Bytes)) {
		t.Fatalf("unexpected bootstrap DBIDHex/TargetFileBytes: hex=%s info=%+v", bootInfo.DBIDHex(), bootInfo)
	}
	bootApplied, err := latticedb.SnapshotApplyBytes(nil, bootDelta)
	if err != nil {
		t.Fatalf("SnapshotApplyBytes(nil, bootDelta) failed: %v", err)
	}
	if !bytes.Equal(bootApplied, v1Bytes) {
		t.Fatalf("bootstrap applied bytes mismatch: got %d bytes, want %d", len(bootApplied), len(v1Bytes))
	}

	// Mutate a single node and compute an incremental LSD1 page delta against m1.
	if _, err := db.Query("CREATE (:AddedInV2 {tag: 'delta-v2'})", nil); err != nil {
		t.Fatalf("mutate v2 failed: %v", err)
	}
	v2Bytes, err := db.Serialize()
	if err != nil {
		t.Fatalf("Serialize v2 failed: %v", err)
	}
	incDelta, err := db.SnapshotDiff(m1)
	if err != nil {
		t.Fatalf("db.SnapshotDiff(m1) failed: %v", err)
	}
	incDeltaFromBytes, err := latticedb.SnapshotDiffBytes(v2Bytes, m1)
	if err != nil {
		t.Fatalf("SnapshotDiffBytes(v2Bytes, m1) failed: %v", err)
	}
	if !bytes.Equal(incDelta, incDeltaFromBytes) {
		t.Fatalf("expected db.SnapshotDiff(m1) and SnapshotDiffBytes(v2Bytes, m1) to match")
	}

	incInfo, err := latticedb.SnapshotInspectDelta(incDelta)
	if err != nil {
		t.Fatalf("SnapshotInspectDelta(incDelta) failed: %v", err)
	}
	if incInfo.IsEncrypted || incInfo.IsBootstrap {
		t.Fatalf("expected plaintext incremental delta, got %+v", incInfo)
	}
	if incInfo.ChangedBlocks == 0 || incInfo.ChangedBlocks >= incInfo.TargetBlocks || incInfo.UnchangedBlocks == 0 {
		t.Fatalf("expected sparse incremental changed blocks, got %+v", incInfo)
	}
	if incInfo.DBID != bootInfo.DBID || incInfo.SavingsRatio <= 0 {
		t.Fatalf("expected matching DBID and positive SavingsRatio, got %+v", incInfo)
	}

	patchedV2, err := latticedb.SnapshotApplyBytes(v1Bytes, incDelta)
	if err != nil {
		t.Fatalf("SnapshotApplyBytes(v1Bytes, incDelta) failed: %v", err)
	}
	if !bytes.Equal(patchedV2, v2Bytes) {
		t.Fatalf("incremental applied bytes did not match v2Bytes byte-for-byte")
	}

	restoredPlain, err := latticedb.Deserialize(patchedV2, latticedb.OpenOptions{})
	if err != nil {
		t.Fatalf("Deserialize(patchedV2) failed: %v", err)
	}
	qr, err := restoredPlain.Query("MATCH (a:AddedInV2) RETURN a.tag AS tag", nil)
	restoredPlain.Close()
	if err != nil || len(qr.Rows) != 1 || qr.Rows[0]["tag"] != "delta-v2" {
		t.Fatalf("unexpected rows from restored plaintext delta DB: rows=%+v err=%v", qr.Rows, err)
	}

	// 2. Zero-knowledge encrypted LENC vault snapshot manifest / diff / inspect / apply
	dir := t.TempDir()
	vaultPath := filepath.Join(dir, "vault.ltdb")
	restoredVaultPath := filepath.Join(dir, "vault-restored.ltdb")
	const vaultKey = "zero-knowledge-snapshot-vault-key"
	const secretV1 = "CONFIDENTIAL-PAYLOAD-ALPHA-V1"
	const secretV2 = "CONFIDENTIAL-PAYLOAD-OMEGA-V2"

	encDB, err := latticedb.Open(vaultPath, latticedb.OpenOptions{
		Create:        true,
		EncryptionKey: vaultKey,
	})
	if err != nil {
		t.Fatalf("Open encrypted vault failed: %v", err)
	}
	err = encDB.Update(func(tx *latticedb.Tx) error {
		for i := 0; i < 35; i++ {
			if _, err := tx.CreateNode(latticedb.CreateNodeOptions{
				Labels: []string{"VaultRecord"},
				Properties: map[string]latticedb.Value{
					"seq":    int64(i),
					"secret": secretV1,
					"pad":    strings.Repeat("encrypted-block-fill-", 12),
				},
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		encDB.Close()
		t.Fatalf("seed encrypted vault failed: %v", err)
	}

	// SnapshotManifest quiesces committed WAL frames into the LENC file on disk.
	encM1, err := encDB.SnapshotManifest()
	if err != nil {
		encDB.Close()
		t.Fatalf("encDB.SnapshotManifest failed: %v", err)
	}
	encV1Bytes, err := os.ReadFile(vaultPath)
	if err != nil {
		encDB.Close()
		t.Fatalf("ReadFile(vaultPath v1) failed: %v", err)
	}
	if !bytes.HasPrefix(encV1Bytes, []byte("LENC")) || bytes.Contains(encV1Bytes, []byte(secretV1)) {
		encDB.Close()
		t.Fatalf("expected encrypted LENC v1 file with zero plaintext leakage")
	}

	// Key-free manifest computation on raw LENC ciphertext must match encDB.SnapshotManifest().
	encM1KeyFree, err := latticedb.SnapshotManifestBytes(encV1Bytes)
	if err != nil {
		encDB.Close()
		t.Fatalf("SnapshotManifestBytes(encV1Bytes) failed: %v", err)
	}
	if !bytes.Equal(encM1, encM1KeyFree) {
		encDB.Close()
		t.Fatalf("expected live and key-free LENC manifests to match")
	}

	// Mutate encrypted vault and export incremental LSD1 delta.
	if _, err := encDB.Query("CREATE (:VaultV2 {secret: $s})", map[string]latticedb.Value{"s": secretV2}); err != nil {
		encDB.Close()
		t.Fatalf("mutate encrypted vault v2 failed: %v", err)
	}
	encDelta, err := encDB.SnapshotDiff(encM1)
	if err != nil {
		encDB.Close()
		t.Fatalf("encDB.SnapshotDiff(encM1) failed: %v", err)
	}
	// Capture the quiesced on-disk LENC bytes immediately after SnapshotDiff
	// (before Close writes a final header page with a fresh AEAD nonce).
	encV2Bytes, err := os.ReadFile(vaultPath)
	if err != nil {
		encDB.Close()
		t.Fatalf("ReadFile(vaultPath v2) failed: %v", err)
	}
	if err := encDB.Close(); err != nil {
		t.Fatalf("Close encrypted vault failed: %v", err)
	}
	if bytes.Contains(encDelta, []byte(secretV1)) || bytes.Contains(encDelta, []byte(secretV2)) {
		t.Fatalf("expected encrypted LSD1 delta to leak zero plaintext")
	}

	encDeltaKeyFree, err := latticedb.SnapshotDiffBytes(encV2Bytes, encM1KeyFree)
	if err != nil {
		t.Fatalf("SnapshotDiffBytes(encV2Bytes, encM1KeyFree) failed: %v", err)
	}
	if !bytes.Equal(encDelta, encDeltaKeyFree) {
		t.Fatalf("expected live and key-free encrypted LSD1 deltas to match")
	}

	encInfo, err := latticedb.SnapshotInspectDelta(encDelta)
	if err != nil {
		t.Fatalf("SnapshotInspectDelta(encDelta) failed: %v", err)
	}
	if !encInfo.IsEncrypted || encInfo.IsBootstrap || encInfo.HeaderSize == 0 {
		t.Fatalf("expected encrypted incremental delta metadata, got %+v", encInfo)
	}
	if encInfo.ChangedBlocks == 0 || encInfo.ChangedBlocks >= encInfo.TargetBlocks {
		t.Fatalf("expected sparse encrypted block delta, got %+v", encInfo)
	}

	// Apply delta onto LENC v1 ciphertext with zero knowledge of the encryption key!
	encPatched, err := latticedb.SnapshotApplyBytes(encV1Bytes, encDelta)
	if err != nil {
		t.Fatalf("SnapshotApplyBytes(encV1Bytes, encDelta) failed: %v", err)
	}
	if !bytes.Equal(encPatched, encV2Bytes) {
		t.Fatalf("patched LENC vault bytes did not match v2 disk bytes byte-for-byte")
	}

	// Tampered delta payload must fail CRC32C check.
	tampered := append([]byte(nil), encDelta...)
	tampered[len(tampered)-1] ^= 0xFF
	if _, err := latticedb.SnapshotApplyBytes(encV1Bytes, tampered); err == nil {
		t.Fatalf("expected tampered delta to fail SnapshotApplyBytes")
	} else {
		assertLatticeErrorCode(t, err, latticedb.ErrorChecksum)
	}

	if err := os.WriteFile(restoredVaultPath, encPatched, 0o600); err != nil {
		t.Fatalf("WriteFile(restoredVaultPath) failed: %v", err)
	}
	reopenedVault, err := latticedb.Open(restoredVaultPath, latticedb.OpenOptions{
		ReadOnly:      true,
		EncryptionKey: vaultKey,
	})
	if err != nil {
		t.Fatalf("Open(restoredVaultPath) failed: %v", err)
	}
	defer reopenedVault.Close()

	v2Res, err := reopenedVault.Query("MATCH (v:VaultV2) RETURN v.secret AS secret", nil)
	if err != nil || len(v2Res.Rows) != 1 || v2Res.Rows[0]["secret"] != secretV2 {
		t.Fatalf("unexpected VaultV2 query result on restored LENC vault: rows=%+v err=%v", v2Res.Rows, err)
	}
}
