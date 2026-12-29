package latticedb_test

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	latticedb "github.com/jeffhajewski/latticedb/bindings/go"
)

func assertLatticeErrorCode(t *testing.T, err error, want latticedb.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with code %v, got nil", want)
	}
	var lerr *latticedb.Error
	if !errors.As(err, &lerr) {
		t.Fatalf("expected *latticedb.Error, got %T (%v)", err, err)
	}
	if lerr.Code != want {
		t.Fatalf("expected error code %v, got %v (%v)", want, lerr.Code, lerr.Message)
	}
}

func TestV024EncryptedVaultsEnvAndBackup(t *testing.T) {
	dir := t.TempDir()
	vaultPath := filepath.Join(dir, "vault.ltdb")
	backupPath := filepath.Join(dir, "vault-backup.ltdb")
	const secretMarker = "TOP-SECRET-QUANTUM-MARKER-024"
	const vaultKey = "correct-horse-battery-staple-024"

	db, err := latticedb.Open(vaultPath, latticedb.OpenOptions{
		Create:           true,
		EncryptionKey:    vaultKey,
		EnableVectors:    true,
		VectorDimensions: 4,
	})
	if err != nil {
		t.Fatalf("Open encrypted vault failed: %v", err)
	}

	if err := db.CreateNodeFTSIndex("Secret", "note"); err != nil {
		db.Close()
		t.Fatalf("CreateNodeFTSIndex failed: %v", err)
	}

	err = db.Update(func(tx *latticedb.Tx) error {
		n, err := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels: []string{"Secret"},
			Properties: map[string]latticedb.Value{
				"code": "S-001",
				"note": secretMarker,
			},
		})
		if err != nil {
			return err
		}
		return tx.SetVector(n.ID, "embedding", []float32{1, 0, 0, 0})
	})
	if err != nil {
		db.Close()
		t.Fatalf("Update encrypted vault failed: %v", err)
	}

	backupStats, err := db.Backup(backupPath)
	if err != nil {
		db.Close()
		t.Fatalf("Encrypted Backup failed: %v", err)
	}
	if backupStats.PagesCopied == 0 || backupStats.BytesCopied == 0 {
		db.Close()
		t.Fatalf("unexpected backup stats: %+v", backupStats)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close encrypted vault failed: %v", err)
	}

	// Verify ciphertext on disk contains no plaintext marker in either vault or backup.
	for _, p := range []string{vaultPath, backupPath} {
		rawBytes, readErr := os.ReadFile(p)
		if readErr != nil {
			t.Fatalf("ReadFile(%s) failed: %v", p, readErr)
		}
		if bytes.Contains(rawBytes, []byte(secretMarker)) {
			t.Fatalf("expected %s to be encrypted at rest, found plaintext marker", p)
		}
	}

	// Wrong key and unencrypted open must fail with ErrorCorruption.
	if badDB, badErr := latticedb.Open(vaultPath, latticedb.OpenOptions{EncryptionKey: "wrong-passphrase"}); badErr == nil {
		badDB.Close()
		t.Fatalf("expected opening encrypted vault with wrong key to fail")
	} else {
		assertLatticeErrorCode(t, badErr, latticedb.ErrorCorruption)
	}
	if plainDB, plainErr := latticedb.Open(vaultPath, latticedb.OpenOptions{}); plainErr == nil {
		plainDB.Close()
		t.Fatalf("expected opening encrypted vault without key to fail")
	} else {
		assertLatticeErrorCode(t, plainErr, latticedb.ErrorCorruption)
	}
	if badBackup, badErr := latticedb.Open(backupPath, latticedb.OpenOptions{EncryptionKey: "wrong-passphrase"}); badErr == nil {
		badBackup.Close()
		t.Fatalf("expected opening encrypted backup with wrong key to fail")
	} else {
		assertLatticeErrorCode(t, badErr, latticedb.ErrorCorruption)
	}

	// Reopen both vault and backup with the right key and verify round-trip.
	for _, p := range []string{vaultPath, backupPath} {
		reopened, openErr := latticedb.Open(p, latticedb.OpenOptions{
			ReadOnly:      true,
			EncryptionKey: vaultKey,
		})
		if openErr != nil {
			t.Fatalf("Reopen(%s) failed: %v", p, openErr)
		}
		qr, qErr := reopened.Query("MATCH (s:Secret) RETURN s.code AS code, s.note AS note", nil)
		if qErr != nil {
			reopened.Close()
			t.Fatalf("Query(%s) failed: %v", p, qErr)
		}
		if len(qr.Rows) != 1 || qr.Rows[0]["note"] != secretMarker {
			reopened.Close()
			t.Fatalf("unexpected rows from %s: %+v", p, qr.Rows)
		}
		vecHits, vErr := reopened.VectorSearch([]float32{1, 0, 0, 0}, latticedb.VectorSearchOptions{K: 1})
		if vErr != nil || len(vecHits) != 1 {
			reopened.Close()
			t.Fatalf("VectorSearch(%s) failed: hits=%+v err=%v", p, vecHits, vErr)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close(%s) failed: %v", p, err)
		}
	}

	// Test transparent LATTICE_ENCRYPTION_KEY environment fallback.
	envPath := filepath.Join(dir, "env-vault.ltdb")
	t.Setenv("LATTICE_ENCRYPTION_KEY", "env-derived-vault-secret")

	// ":memory:" must continue opening cleanly even when LATTICE_ENCRYPTION_KEY is set.
	memDB, err := latticedb.Open(":memory:", latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open(:memory:) with LATTICE_ENCRYPTION_KEY failed: %v", err)
	}
	_ = memDB.Close()

	envDB, err := latticedb.Open(envPath, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open with LATTICE_ENCRYPTION_KEY failed: %v", err)
	}
	if _, err := envDB.Query("CREATE (:EnvSecret {token: $tok})", map[string]latticedb.Value{"tok": secretMarker}); err != nil {
		envDB.Close()
		t.Fatalf("Query write on env vault failed: %v", err)
	}
	if err := envDB.Close(); err != nil {
		t.Fatalf("Close env vault failed: %v", err)
	}

	rawEnvBytes, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatalf("ReadFile(envPath) failed: %v", err)
	}
	if bytes.Contains(rawEnvBytes, []byte(secretMarker)) {
		t.Fatalf("expected env-keyed vault to be encrypted on disk")
	}

	envReopened, err := latticedb.Open(envPath, latticedb.OpenOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("Reopen via LATTICE_ENCRYPTION_KEY failed: %v", err)
	}
	defer envReopened.Close()
	qr, err := envReopened.Query("MATCH (e:EnvSecret) RETURN e.token AS tok", nil)
	if err != nil || len(qr.Rows) != 1 || qr.Rows[0]["tok"] != secretMarker {
		t.Fatalf("unexpected env vault rows: rows=%+v err=%v", qr.Rows, err)
	}
}

func TestV024UpsertNodeByKeyAndHasVector(t *testing.T) {
	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{
		Create:           true,
		EnableVectors:    true,
		VectorDimensions: 4,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	// Without a declared (Service, slug) property index, UpsertNodeByKey must return ErrorUnsupported.
	err = db.Update(func(tx *latticedb.Tx) error {
		_, upsertErr := tx.UpsertNodeByKey("Service", "slug", "auth-api", map[string]latticedb.Value{"tier": int64(1)})
		assertLatticeErrorCode(t, upsertErr, latticedb.ErrorUnsupported)
		return nil
	})
	if err != nil {
		t.Fatalf("Update check missing index failed: %v", err)
	}

	if err := db.CreateNodePropertyIndex("Service", "slug"); err != nil {
		t.Fatalf("CreateNodePropertyIndex failed: %v", err)
	}
	if err := db.CreateNodeVectorIndex("Service", "code_vec", 4); err != nil {
		t.Fatalf("CreateNodeVectorIndex failed: %v", err)
	}

	var svcID latticedb.NodeID
	err = db.Update(func(tx *latticedb.Tx) error {
		first, err := tx.UpsertNodeByKey("Service", "slug", "auth-api", map[string]latticedb.Value{
			"tier":   int64(1),
			"legacy": "v1",
		})
		if err != nil {
			return err
		}
		if !first.Created || first.NodeID == 0 {
			t.Fatalf("expected Created=true, got %+v", first)
		}
		svcID = first.NodeID

		second, err := tx.UpsertNodeByKey("Service", "slug", "auth-api", map[string]latticedb.Value{
			"tier":   int64(2),
			"legacy": nil, // removes property
			"owner":  "security",
		})
		if err != nil {
			return err
		}
		if second.Created || second.NodeID != svcID {
			t.Fatalf("expected idempotent update on %d, got %+v", svcID, second)
		}

		// Zero-copy HasVector probes before and after setting global + scoped vectors.
		for _, key := range []string{"", "embedding", "code_vec"} {
			has, err := tx.HasVector(svcID, key)
			if err != nil {
				return err
			}
			if has {
				t.Fatalf("expected HasVector(%q)=false initially", key)
			}
		}

		if err := tx.SetVector(svcID, "", []float32{1, 0, 0, 0}); err != nil {
			return err
		}
		if err := tx.SetVector(svcID, "code_vec", []float32{0, 1, 0, 0}); err != nil {
			return err
		}

		for _, key := range []string{"", "embedding", "code_vec"} {
			has, err := tx.HasVector(svcID, key)
			if err != nil {
				return err
			}
			if !has {
				t.Fatalf("expected HasVector(%q)=true after SetVector", key)
			}
		}

		if _, err := tx.HasVector(latticedb.NodeID(999999), ""); err == nil {
			t.Fatalf("expected HasVector on missing node to return ErrorNotFound")
		} else {
			assertLatticeErrorCode(t, err, latticedb.ErrorNotFound)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	err = db.View(func(tx *latticedb.Tx) error {
		node, err := tx.GetNode(svcID)
		if err != nil {
			return err
		}
		if node.Properties["slug"] != "auth-api" || node.Properties["tier"] != int64(2) || node.Properties["owner"] != "security" {
			t.Fatalf("unexpected upserted properties: %+v", node.Properties)
		}
		if _, exists := node.Properties["legacy"]; exists {
			t.Fatalf("expected nil property in upsert to remove legacy, got %+v", node.Properties)
		}
		hasGlobal, err := tx.HasVector(svcID, "")
		if err != nil || !hasGlobal {
			t.Fatalf("expected committed global vector: has=%v err=%v", hasGlobal, err)
		}
		hasScoped, err := tx.HasVector(svcID, "code_vec")
		if err != nil || !hasScoped {
			t.Fatalf("expected committed scoped vector: has=%v err=%v", hasScoped, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("View failed: %v", err)
	}

	// Remove global vector while keeping scoped vector.
	err = db.Update(func(tx *latticedb.Tx) error {
		if err := tx.RemoveVector(svcID, "embedding"); err != nil {
			return err
		}
		hasGlobal, err := tx.HasVector(svcID, "")
		if err != nil || hasGlobal {
			t.Fatalf("expected HasVector(\"\")=false after RemoveVector, got has=%v err=%v", hasGlobal, err)
		}
		hasScoped, err := tx.HasVector(svcID, "code_vec")
		if err != nil || !hasScoped {
			t.Fatalf("expected HasVector(\"code_vec\")=true to remain, got has=%v err=%v", hasScoped, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("RemoveVector Update failed: %v", err)
	}
}

func TestV024AssertTemporalEdgeAndCypherAsOf(t *testing.T) {
	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	var aliceID, acmeID, globexID latticedb.NodeID
	var firstEdgeID latticedb.EdgeID

	err = db.Update(func(tx *latticedb.Tx) error {
		alice, err := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels:     []string{"Person"},
			Properties: map[string]latticedb.Value{"name": "Alice"},
		})
		if err != nil {
			return err
		}
		acme, err := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels:     []string{"Company"},
			Properties: map[string]latticedb.Value{"name": "Acme"},
		})
		if err != nil {
			return err
		}
		globex, err := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels:     []string{"Company"},
			Properties: map[string]latticedb.Value{"name": "Globex"},
		})
		if err != nil {
			return err
		}
		aliceID, acmeID, globexID = alice.ID, acme.ID, globex.ID

		r1, err := tx.AssertTemporalEdge(latticedb.TemporalEdgeOptions{
			SourceID:    aliceID,
			TargetID:    acmeID,
			EdgeType:    "WORKS_AT",
			ValidFromMS: 1000,
			Properties:  map[string]latticedb.Value{"role": "Engineer"},
		})
		if err != nil {
			return err
		}
		if r1.EdgeID == 0 || r1.SupersededCount != 0 {
			t.Fatalf("unexpected r1: %+v", r1)
		}
		firstEdgeID = r1.EdgeID

		// Coalesce onto same active target: updates properties in place without superseding.
		r2, err := tx.AssertTemporalEdge(latticedb.TemporalEdgeOptions{
			SourceID:    aliceID,
			TargetID:    acmeID,
			EdgeType:    "WORKS_AT",
			ValidFromMS: 1500,
			Properties:  map[string]latticedb.Value{"role": "Staff Engineer"},
		})
		if err != nil {
			return err
		}
		if r2.EdgeID != firstEdgeID || r2.SupersededCount != 0 {
			t.Fatalf("expected coalesced edge %d with 0 superseded, got %+v", firstEdgeID, r2)
		}

		// Transition to Globex at t=2000: atomically closes Acme's valid_to to 2000.
		r3, err := tx.AssertTemporalEdge(latticedb.TemporalEdgeOptions{
			SourceID:    aliceID,
			TargetID:    globexID,
			EdgeType:    "WORKS_AT",
			ValidFromMS: 2000,
			Properties:  map[string]latticedb.Value{"role": "Principal Engineer"},
		})
		if err != nil {
			return err
		}
		if r3.EdgeID == firstEdgeID || r3.SupersededCount != 1 {
			t.Fatalf("expected new edge and 1 superseded edge, got %+v", r3)
		}

		vt, ok, err := tx.GetEdgeProperty(firstEdgeID, "valid_to")
		if err != nil || !ok || vt != int64(2000) {
			t.Fatalf("expected closed valid_to=2000 on first edge, got val=%v ok=%v err=%v", vt, ok, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Update temporal edges failed: %v", err)
	}

	at1200, err := db.Query(
		"MATCH (p:Person {name: 'Alice'})-[r:WORKS_AT]->(c:Company) AS OF 1200 RETURN c.name AS company, r.role AS role",
		nil,
	)
	if err != nil {
		t.Fatalf("AS OF 1200 query failed: %v", err)
	}
	if len(at1200.Rows) != 1 || at1200.Rows[0]["company"] != "Acme" || at1200.Rows[0]["role"] != "Staff Engineer" {
		t.Fatalf("unexpected AS OF 1200 result: %+v", at1200.Rows)
	}

	at2500, err := db.Query(
		"MATCH (p:Person {name: 'Alice'})-[r:WORKS_AT]->(c:Company) AS OF 2500 RETURN c.name AS company, r.role AS role",
		nil,
	)
	if err != nil {
		t.Fatalf("AS OF 2500 query failed: %v", err)
	}
	if len(at2500.Rows) != 1 || at2500.Rows[0]["company"] != "Globex" || at2500.Rows[0]["role"] != "Principal Engineer" {
		t.Fatalf("unexpected AS OF 2500 result: %+v", at2500.Rows)
	}
}

func TestV024ForgetClosureTombstoneAndHardDelete(t *testing.T) {
	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{
		Create:           true,
		EnableVectors:    true,
		VectorDimensions: 4,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.CreateNodeFTSIndex("Knowledge", "text"); err != nil {
		t.Fatalf("CreateNodeFTSIndex failed: %v", err)
	}

	buildDAG := func(tx *latticedb.Tx, prefix, keyword string) (doc, chunk, claim, summary latticedb.NodeID) {
		mk := func(extID, text string, vec []float32) latticedb.NodeID {
			n, err := tx.CreateNode(latticedb.CreateNodeOptions{
				Labels: []string{"Knowledge", "Sensitive"},
				Properties: map[string]latticedb.Value{
					"external_id": extID,
					"text":        text,
				},
			})
			if err != nil {
				t.Fatalf("CreateNode failed: %v", err)
			}
			if err := tx.SetVector(n.ID, "embedding", vec); err != nil {
				t.Fatalf("SetVector failed: %v", err)
			}
			return n.ID
		}
		doc = mk(prefix+"-doc", keyword+" raw source document", []float32{1, 0, 0, 0})
		chunk = mk(prefix+"-chunk", keyword+" extracted chunk", []float32{0.9, 0.1, 0, 0})
		claim = mk(prefix+"-claim", keyword+" factual claim", []float32{0.8, 0.2, 0, 0})
		summary = mk(prefix+"-summary", keyword+" executive summary", []float32{0.7, 0.3, 0, 0})

		if _, err := tx.CreateEdge(doc, chunk, "HAS_CHUNK", latticedb.CreateEdgeOptions{}); err != nil {
			t.Fatalf("CreateEdge HAS_CHUNK failed: %v", err)
		}
		if _, err := tx.CreateEdge(claim, chunk, "EVIDENCED_BY", latticedb.CreateEdgeOptions{}); err != nil {
			t.Fatalf("CreateEdge EVIDENCED_BY failed: %v", err)
		}
		if _, err := tx.CreateEdge(summary, claim, "DERIVED_FROM", latticedb.CreateEdgeOptions{}); err != nil {
			t.Fatalf("CreateEdge DERIVED_FROM failed: %v", err)
		}
		return doc, chunk, claim, summary
	}

	var docA, chunkA, claimA, summaryA latticedb.NodeID
	var docB, chunkB, claimB, summaryB latticedb.NodeID
	var untouchedID latticedb.NodeID
	tombstoneTS := int64(1700000123456)

	err = db.Update(func(tx *latticedb.Tx) error {
		docA, chunkA, claimA, summaryA = buildDAG(tx, "gdpr-a", "zephyrsecret")
		docB, chunkB, claimB, summaryB = buildDAG(tx, "gdpr-b", "orionsecret")

		keep, err := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels: []string{"Knowledge"},
			Properties: map[string]latticedb.Value{
				"external_id": "keep-1",
				"text":        "public retainable knowledge entry",
			},
		})
		if err != nil {
			return err
		}
		untouchedID = keep.ID

		// Default ForgetMode zero-value MUST perform tombstone invalidation.
		statsA, err := tx.ForgetClosure([]latticedb.NodeID{docA}, latticedb.ForgetClosureOptions{
			PreserveProperty: "external_id",
			RemoveLabels:     []string{"Sensitive"},
			TimestampMS:      &tombstoneTS,
		})
		if err != nil {
			return err
		}
		if statsA.RootsProcessed != 1 || statsA.DerivedAffected != 3 {
			t.Fatalf("expected RootsProcessed=1 DerivedAffected=3 for tombstone, got %+v", statsA)
		}

		// Explicit ForgetHardDelete removes nodes and edges completely.
		statsB, err := tx.ForgetClosure([]latticedb.NodeID{docB}, latticedb.ForgetClosureOptions{
			Mode: latticedb.ForgetHardDelete,
		})
		if err != nil {
			return err
		}
		if statsB.RootsProcessed != 1 || statsB.DerivedAffected != 3 {
			t.Fatalf("expected RootsProcessed=1 DerivedAffected=3 for hard delete, got %+v", statsB)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Update ForgetClosure failed: %v", err)
	}

	// Verify tombstone semantics on DAG A and hard-delete semantics on DAG B.
	err = db.View(func(tx *latticedb.Tx) error {
		for _, id := range []latticedb.NodeID{docA, chunkA, claimA, summaryA} {
			node, err := tx.GetNode(id)
			if err != nil {
				return err
			}
			if node == nil {
				t.Fatalf("expected tombstoned node %d to remain in graph", id)
			}
			if node.Properties["deleted"] != true || node.Properties["deleted_at"] != tombstoneTS {
				t.Fatalf("expected deleted=true and deleted_at=%d on %d, got %+v", tombstoneTS, id, node.Properties)
			}
			if _, ok := node.Properties["external_id"]; !ok {
				t.Fatalf("expected preserved external_id on %d, got %+v", id, node.Properties)
			}
			if _, ok := node.Properties["text"]; ok {
				t.Fatalf("expected text property scrubbed on %d, got %+v", id, node.Properties)
			}
			for _, lbl := range node.Labels {
				if lbl == "Sensitive" {
					t.Fatalf("expected Sensitive label removed on %d, got %v", id, node.Labels)
				}
			}
			hasVec, err := tx.HasVector(id, "")
			if err != nil || hasVec {
				t.Fatalf("expected vector scrubbed on tombstoned node %d: has=%v err=%v", id, hasVec, err)
			}
		}

		for _, id := range []latticedb.NodeID{docB, chunkB, claimB, summaryB} {
			exists, err := tx.NodeExists(id)
			if err != nil || exists {
				t.Fatalf("expected hard-deleted node %d not to exist: exists=%v err=%v", id, exists, err)
			}
		}

		keepNode, err := tx.GetNode(untouchedID)
		if err != nil || keepNode == nil || keepNode.Properties["text"] != "public retainable knowledge entry" {
			t.Fatalf("expected untouched node preserved, got %+v (err=%v)", keepNode, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("View verification failed: %v", err)
	}

	// Forgotten FTS terms must produce zero matches.
	for _, kw := range []string{"zephyrsecret", "orionsecret"} {
		hits, err := db.FTSSearch("Knowledge", "text", kw, latticedb.FTSSearchOptions{Limit: 10})
		if err != nil {
			t.Fatalf("FTSSearch(%s) failed: %v", kw, err)
		}
		if len(hits) != 0 {
			t.Fatalf("expected 0 FTS hits for forgotten term %q, got %+v", kw, hits)
		}
	}
}

func TestV024FilteredSearchAndContextOptionsV4(t *testing.T) {
	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{
		Create:           true,
		EnableVectors:    true,
		VectorDimensions: 4,
	})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.CreateNodePropertyIndex("Doc", "tenant"); err != nil {
		t.Fatalf("CreateNodePropertyIndex failed: %v", err)
	}
	if err := db.CreateNodeFTSIndex("Doc", "body"); err != nil {
		t.Fatalf("CreateNodeFTSIndex failed: %v", err)
	}
	if err := db.CreateNodeVectorIndex("Doc", "emb", 4); err != nil {
		t.Fatalf("CreateNodeVectorIndex failed: %v", err)
	}

	var alphaEarly, alphaInWindow, alphaTimeless latticedb.NodeID

	err = db.Update(func(tx *latticedb.Tx) error {
		// Insert 20 closer/higher-scoring distractor docs for tenant "beta" so naive post-filtering would starve k=2.
		for i := 0; i < 20; i++ {
			bNode, err := tx.CreateNode(latticedb.CreateNodeOptions{
				Labels: []string{"Doc"},
				Properties: map[string]latticedb.Value{
					"tenant":     "beta",
					"body":       "distributed consensus protocol replication quorum",
					"valid_from": int64(600),
					"valid_to":   int64(800),
				},
			})
			if err != nil {
				return err
			}
			vec := []float32{1.0, 0.01, 0, 0}
			if err := tx.SetVector(bNode.ID, "", vec); err != nil {
				return err
			}
			if err := tx.SetVector(bNode.ID, "emb", vec); err != nil {
				return err
			}
		}

		mkAlpha := func(body string, vf, vt any, vec []float32) latticedb.NodeID {
			props := map[string]latticedb.Value{
				"tenant": "alpha",
				"body":   body,
			}
			if vf != nil {
				props["valid_from"] = vf
			}
			if vt != nil {
				props["valid_to"] = vt
			}
			n, err := tx.CreateNode(latticedb.CreateNodeOptions{
				Labels:     []string{"Doc"},
				Properties: props,
			})
			if err != nil {
				t.Fatalf("CreateNode alpha failed: %v", err)
			}
			if err := tx.SetVector(n.ID, "", vec); err != nil {
				t.Fatalf("SetVector global failed: %v", err)
			}
			if err := tx.SetVector(n.ID, "emb", vec); err != nil {
				t.Fatalf("SetVector scoped failed: %v", err)
			}
			return n.ID
		}

		alphaEarly = mkAlpha("distributed consensus early draft", int64(100), int64(200), []float32{0.92, 0.3, 0, 0})
		alphaInWindow = mkAlpha("distributed consensus active window spec", int64(500), int64(900), []float32{0.95, 0.2, 0, 0})
		alphaTimeless = mkAlpha("distributed consensus timeless glossary", nil, nil, []float32{0.90, 0.35, 0, 0})

		// Verify tx-scoped filtered vector search (scoped & global) and filtered FTS inside uncommitted write tx.
		txVecHits, err := tx.VectorSearchFiltered("Doc", "emb", []float32{1, 0, 0, 0}, 2, 64, "tenant", "alpha")
		if err != nil {
			return err
		}
		if len(txVecHits) != 2 {
			t.Fatalf("expected 2 pre-filtered scoped vector hits in tx, got %+v", txVecHits)
		}
		for _, h := range txVecHits {
			if h.NodeID != alphaEarly && h.NodeID != alphaInWindow && h.NodeID != alphaTimeless {
				t.Fatalf("unexpected non-alpha node %d in tx.VectorSearchFiltered", h.NodeID)
			}
		}

		txFTSHits, err := tx.FTSSearchFiltered("Doc", "body", "distributed consensus", 5, "tenant", "alpha")
		if err != nil {
			return err
		}
		if len(txFTSHits) != 3 {
			t.Fatalf("expected 3 pre-filtered FTS hits in tx, got %+v", txFTSHits)
		}

		winStart := int64(400)
		winEnd := int64(1000)
		txCtx, err := tx.RetrieveContext(latticedb.ContextOptions{
			Query:          "distributed consensus",
			FTSLabel:       "Doc",
			FTSProperty:    "body",
			QueryVector:    []float32{1, 0, 0, 0},
			VectorLabel:    "Doc",
			VectorProperty: "emb",
			WindowStartMS:  &winStart,
			WindowEndMS:    &winEnd,
			WindowStrict:   true,
			FilterProperty: "tenant",
			FilterValue:    "alpha",
			MaxHops:        1,
			MaxNodes:       10,
		})
		if err != nil {
			return err
		}
		if len(txCtx.Nodes) != 1 || txCtx.Nodes[0].ID != alphaInWindow {
			t.Fatalf("expected tx.RetrieveContext v4 strict window+filter to isolate node %d, got %+v", alphaInWindow, txCtx.Nodes)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	// Verify DB-level filtered vector search on both scoped index ("Doc", "emb") and global index ("", "").
	scopedVecHits, err := db.VectorSearchFiltered("Doc", "emb", []float32{1, 0, 0, 0}, 2, 64, "tenant", "alpha")
	if err != nil {
		t.Fatalf("db.VectorSearchFiltered scoped failed: %v", err)
	}
	if len(scopedVecHits) != 2 || scopedVecHits[0].NodeID != alphaInWindow {
		t.Fatalf("unexpected scoped VectorSearchFiltered results: %+v", scopedVecHits)
	}

	globalVecHits, err := db.VectorSearchFiltered("", "", []float32{1, 0, 0, 0}, 2, 64, "tenant", "alpha")
	if err != nil {
		t.Fatalf("db.VectorSearchFiltered global failed: %v", err)
	}
	if len(globalVecHits) != 2 || globalVecHits[0].NodeID != alphaInWindow {
		t.Fatalf("unexpected global VectorSearchFiltered results: %+v", globalVecHits)
	}

	ftsHits, err := db.FTSSearchFiltered("Doc", "body", "distributed consensus", 5, "tenant", "alpha")
	if err != nil {
		t.Fatalf("db.FTSSearchFiltered failed: %v", err)
	}
	if len(ftsHits) != 3 {
		t.Fatalf("expected 3 alpha FTS hits, got %+v", ftsHits)
	}

	winStart := int64(400)
	winEnd := int64(1000)
	strictCtx, err := db.RetrieveContext(latticedb.ContextOptions{
		Query:          "distributed consensus",
		FTSLabel:       "Doc",
		FTSProperty:    "body",
		QueryVector:    []float32{1, 0, 0, 0},
		VectorLabel:    "Doc",
		VectorProperty: "emb",
		WindowStartMS:  &winStart,
		WindowEndMS:    &winEnd,
		WindowStrict:   true,
		FilterProperty: "tenant",
		FilterValue:    "alpha",
		MaxHops:        1,
		MaxNodes:       10,
	})
	if err != nil {
		t.Fatalf("db.RetrieveContext v4 strict failed: %v", err)
	}
	if len(strictCtx.Nodes) != 1 || strictCtx.Nodes[0].ID != alphaInWindow {
		t.Fatalf("expected strict window+filter to return only %d, got %+v", alphaInWindow, strictCtx.Nodes)
	}

	// Non-strict window keeps timeless alpha node while still excluding beta tenant.
	softCtx, err := db.RetrieveContext(latticedb.ContextOptions{
		Query:          "distributed consensus",
		FTSLabel:       "Doc",
		FTSProperty:    "body",
		WindowStartMS:  &winStart,
		WindowEndMS:    &winEnd,
		WindowStrict:   false,
		FilterProperty: "tenant",
		FilterValue:    "alpha",
		MaxHops:        1,
		MaxNodes:       10,
	})
	if err != nil {
		t.Fatalf("db.RetrieveContext v4 soft window failed: %v", err)
	}
	for _, n := range softCtx.Nodes {
		if n.Properties["tenant"] != "alpha" {
			t.Fatalf("expected only tenant=alpha in softCtx, got %+v", n)
		}
	}
	if len(softCtx.Nodes) < 2 {
		t.Fatalf("expected soft window to include timeless alpha node, got %+v", softCtx.Nodes)
	}
}

func TestV024GraphAnalyticsPageRankAndLeiden(t *testing.T) {
	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	// Build two triangles (A1-A2-A3 and B1-B2-B3) connected by a bridge A1->B1, with A1 receiving extra incoming citations.
	setupCypher := `
		CREATE (a1:Paper {name: 'A1'}),
		       (a2:Paper {name: 'A2'}),
		       (a3:Paper {name: 'A3'}),
		       (b1:Paper {name: 'B1'}),
		       (b2:Paper {name: 'B2'}),
		       (b3:Paper {name: 'B3'}),
		       (a2)-[:CITES]->(a1), (a1)-[:CITES]->(a2),
		       (a3)-[:CITES]->(a1), (a1)-[:CITES]->(a3),
		       (a2)-[:CITES]->(a3), (a3)-[:CITES]->(a2),
		       (b2)-[:CITES]->(b1), (b1)-[:CITES]->(b2),
		       (b3)-[:CITES]->(b1), (b1)-[:CITES]->(b3),
		       (b2)-[:CITES]->(b3), (b3)-[:CITES]->(b2),
		       (b1)-[:CITES]->(a1)
	`
	if _, err := db.Query(setupCypher, nil); err != nil {
		t.Fatalf("setup graph failed: %v", err)
	}

	pr, err := db.Query(
		"CALL algo.pageRank({damping: 0.85, maxIterations: 50}) YIELD node, score, rank RETURN node.name AS name, score, rank ORDER BY rank ASC",
		nil,
	)
	if err != nil {
		t.Fatalf("CALL algo.pageRank failed: %v", err)
	}
	if len(pr.Rows) != 6 {
		t.Fatalf("expected 6 pageRank rows, got %d", len(pr.Rows))
	}
	if pr.Rows[0]["name"] != "A1" || pr.Rows[0]["rank"] != int64(1) {
		t.Fatalf("expected A1 ranked #1 by PageRank, got %+v", pr.Rows[0])
	}
	var sum float64
	for _, r := range pr.Rows {
		s, ok := r["score"].(float64)
		if !ok || s <= 0 {
			t.Fatalf("expected positive float64 score, got %+v", r)
		}
		sum += s
	}
	if math.Abs(sum-1.0) > 1e-3 {
		t.Fatalf("expected PageRank scores to sum ~1.0, got %f", sum)
	}

	leiden, err := db.Query(
		"CALL algo.leiden({resolution: 1.0}) YIELD node, communityId, communitySize, modularity RETURN node.name AS name, communityId, communitySize, modularity",
		nil,
	)
	if err != nil {
		t.Fatalf("CALL algo.leiden failed: %v", err)
	}
	if len(leiden.Rows) != 6 {
		t.Fatalf("expected 6 leiden rows, got %d", len(leiden.Rows))
	}
	commByName := make(map[string]int64, 6)
	for _, r := range leiden.Rows {
		name, _ := r["name"].(string)
		cid, ok := r["communityId"].(int64)
		if !ok {
			t.Fatalf("expected int64 communityId, got %+v", r)
		}
		mod, mOk := r["modularity"].(float64)
		if !mOk || mod <= 0.1 {
			t.Fatalf("expected positive modularity > 0.1 on barbell cliques, got %+v", r)
		}
		commByName[name] = cid
	}
	if commByName["A1"] != commByName["A2"] || commByName["A2"] != commByName["A3"] {
		t.Fatalf("expected clique A in one Leiden community, got %+v", commByName)
	}
	if commByName["B1"] != commByName["B2"] || commByName["B2"] != commByName["B3"] {
		t.Fatalf("expected clique B in one Leiden community, got %+v", commByName)
	}
	if commByName["A1"] == commByName["B1"] {
		t.Fatalf("expected cliques A and B separated by Leiden, got %+v", commByName)
	}
}
