package latticedb

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func TestRejectedCloseRetainsDatabaseHandle(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "close-active-transaction.db")
	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}

	tx, err := db.BeginRead()
	if err != nil {
		t.Fatalf("begin read: %v", err)
	}

	err = db.Close()
	var latticeErr *Error
	if !errors.As(err, &latticeErr) || latticeErr.Code != ErrorInvalidArg {
		t.Fatalf("close with active transaction = %v, want ErrorInvalidArg", err)
	}
	if !db.IsOpen() {
		t.Fatal("database should remain open after rejected close")
	}

	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback read: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db after rollback: %v", err)
	}
}

func TestNodePropertyRoundTripAndMissingVsNull(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")

	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	var nodeID NodeID
	err = db.Update(func(tx *Tx) error {
		node, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Person", "Employee"},
			Properties: map[string]Value{
				"name":    "Alice",
				"profile": map[string]Value{"active": true, "tags": []Value{"graph", int64(7)}},
				"payload": []byte{1, 2, 3},
				"vector":  []float32{1.0, 2.5, 3.0},
				"note":    nil,
			},
		})
		if err != nil {
			return err
		}
		nodeID = node.ID
		return nil
	})
	if err != nil {
		t.Fatalf("update db: %v", err)
	}

	if _, statErr := os.Stat(dbPath); statErr != nil {
		t.Fatalf("stat db file: %v", statErr)
	}

	err = db.View(func(tx *Tx) error {
		node, err := tx.GetNode(nodeID)
		if err != nil {
			return err
		}
		if node == nil {
			t.Fatalf("expected node to exist")
		}
		if !reflect.DeepEqual(node.Labels, []string{"Person", "Employee"}) {
			t.Fatalf("unexpected labels: %#v", node.Labels)
		}

		profile, ok, err := tx.GetProperty(nodeID, "profile")
		if err != nil {
			return err
		}
		if !ok {
			t.Fatalf("expected profile property")
		}
		expectedProfile := map[string]any{
			"active": true,
			"tags":   []any{"graph", int64(7)},
		}
		if !reflect.DeepEqual(profile, expectedProfile) {
			t.Fatalf("unexpected profile: %#v", profile)
		}

		// A nil value stores no property, as null does in Cypher. Up to
		// 0.18.0 it stored a null.
		note, ok, err := tx.GetProperty(nodeID, "note")
		if err != nil {
			return err
		}
		if ok {
			t.Fatalf("expected no note property, got %#v", note)
		}

		missing, ok, err := tx.GetProperty(nodeID, "missing")
		if err != nil {
			return err
		}
		if ok {
			t.Fatalf("expected missing property, got %#v", missing)
		}

		return nil
	})
	if err != nil {
		t.Fatalf("view db: %v", err)
	}
}

func TestEdgePropertiesAndQueryRoundTrip(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "query.db")

	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	var aliceID NodeID
	var edgeID EdgeID
	err = db.Update(func(tx *Tx) error {
		alice, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Person"},
			Properties: map[string]Value{
				"name": "Alice",
			},
		})
		if err != nil {
			return err
		}
		bob, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Person"},
			Properties: map[string]Value{
				"name": "Bob",
			},
		})
		if err != nil {
			return err
		}

		edge, err := tx.CreateEdge(alice.ID, bob.ID, "KNOWS", CreateEdgeOptions{
			Properties: map[string]Value{
				"meta": map[string]Value{"since": int64(2024), "weights": []Value{float64(0.5), float64(0.75)}},
			},
		})
		if err != nil {
			return err
		}

		aliceID = alice.ID
		edgeID = edge.ID
		return nil
	})
	if err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	err = db.View(func(tx *Tx) error {
		meta, ok, err := tx.GetEdgeProperty(edgeID, "meta")
		if err != nil {
			return err
		}
		if !ok {
			t.Fatalf("expected edge property")
		}
		expectedMeta := map[string]any{
			"since":   int64(2024),
			"weights": []any{float64(0.5), float64(0.75)},
		}
		if !reflect.DeepEqual(meta, expectedMeta) {
			t.Fatalf("unexpected edge property: %#v", meta)
		}

		result, err := tx.Query(
			"MATCH (n:Person) WHERE n.name = $name RETURN $payload AS payload, n.name AS person",
			map[string]Value{
				"name": "Alice",
				"payload": map[string]Value{
					"labels": []Value{"Person", "Employee"},
					"state":  map[string]Value{"active": true},
				},
			},
		)
		if err != nil {
			return err
		}

		if !reflect.DeepEqual(result.Columns, []string{"payload", "person"}) {
			t.Fatalf("unexpected columns: %#v", result.Columns)
		}
		if len(result.Rows) != 1 {
			t.Fatalf("expected 1 row, got %d", len(result.Rows))
		}
		expectedPayload := map[string]any{
			"labels": []any{"Person", "Employee"},
			"state":  map[string]any{"active": true},
		}
		if !reflect.DeepEqual(result.Rows[0]["payload"], expectedPayload) {
			t.Fatalf("unexpected payload: %#v", result.Rows[0]["payload"])
		}
		if result.Rows[0]["person"] != "Alice" {
			t.Fatalf("unexpected person value: %#v", result.Rows[0]["person"])
		}

		outgoing, err := tx.GetOutgoingEdges(aliceID)
		if err != nil {
			return err
		}
		if len(outgoing) != 1 {
			t.Fatalf("expected 1 outgoing edge, got %d", len(outgoing))
		}
		if outgoing[0].ID != edgeID {
			t.Fatalf("unexpected outgoing edge id: %d", outgoing[0].ID)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("view db: %v", err)
	}
}

func TestExplicitPropertyIndexes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "property-indexes.db")

	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	var aliceID NodeID
	var bobID NodeID
	var edgeID EdgeID
	err = db.Update(func(tx *Tx) error {
		alice, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Person"},
			Properties: map[string]Value{"email": "alice@example.com"},
		})
		if err != nil {
			return err
		}
		bob, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Person"},
			Properties: map[string]Value{"email": "bob@example.com"},
		})
		if err != nil {
			return err
		}
		edge, err := tx.CreateEdge(alice.ID, bob.ID, "KNOWS", CreateEdgeOptions{
			Properties: map[string]Value{"since": int64(2024)},
		})
		if err != nil {
			return err
		}
		aliceID = alice.ID
		bobID = bob.ID
		edgeID = edge.ID
		return nil
	})
	if err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	readTx, err := db.BeginRead()
	if err != nil {
		t.Fatalf("begin read before index creation: %v", err)
	}
	_, err = readTx.FindNodesByLabelProperty(
		"Person",
		"email",
		"alice@example.com",
		100,
	)
	var latticeErr *Error
	if !errors.As(err, &latticeErr) || latticeErr.Code != ErrorUnsupported {
		t.Fatalf("lookup without index = %v, want ErrorUnsupported", err)
	}
	if err := readTx.Rollback(); err != nil {
		t.Fatalf("rollback pre-index read: %v", err)
	}

	if err := db.CreateNodePropertyIndex("Person", "email"); err != nil {
		t.Fatalf("create node property index: %v", err)
	}
	if err := db.CreateEdgePropertyIndex("KNOWS", "since"); err != nil {
		t.Fatalf("create edge property index: %v", err)
	}

	err = db.View(func(tx *Tx) error {
		nodeIDs, err := tx.FindNodesByLabelProperty(
			"Person",
			"email",
			"alice@example.com",
			100,
		)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(nodeIDs, []NodeID{aliceID}) {
			t.Fatalf("node property lookup = %#v, want Alice", nodeIDs)
		}

		edgeIDs, err := tx.FindEdgesByTypeProperty("KNOWS", "since", int64(2024), 100)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(edgeIDs, []EdgeID{edgeID}) {
			t.Fatalf("edge property lookup = %#v, want edge %d", edgeIDs, edgeID)
		}

		_, err = tx.FindNodesByLabelProperty("Person", "email", "alice@example.com", 0)
		if !errors.As(err, &latticeErr) || latticeErr.Code != ErrorInvalidArg {
			t.Fatalf("zero-limit lookup = %v, want ErrorInvalidArg", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read property indexes: %v", err)
	}

	err = db.Update(func(tx *Tx) error {
		if err := tx.SetProperty(bobID, "email", "alice@example.com"); err != nil {
			return err
		}
		nodeIDs, err := tx.FindNodesByLabelProperty(
			"Person",
			"email",
			"alice@example.com",
			100,
		)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(nodeIDs, []NodeID{aliceID, bobID}) {
			t.Fatalf("transactional node property lookup = %#v, want Alice and Bob", nodeIDs)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("update indexed property: %v", err)
	}

	if err := db.DropNodePropertyIndex("Person", "email"); err != nil {
		t.Fatalf("drop node property index: %v", err)
	}
	if err := db.DropEdgePropertyIndex("KNOWS", "since"); err != nil {
		t.Fatalf("drop edge property index: %v", err)
	}

	readTx, err = db.BeginRead()
	if err != nil {
		t.Fatalf("begin read after index drop: %v", err)
	}
	_, err = readTx.FindEdgesByTypeProperty("KNOWS", "since", int64(2024), 100)
	if !errors.As(err, &latticeErr) || latticeErr.Code != ErrorUnsupported {
		t.Fatalf("lookup after index drop = %v, want ErrorUnsupported", err)
	}
	if err := readTx.Rollback(); err != nil {
		t.Fatalf("rollback post-drop read: %v", err)
	}
}

func TestTypedEdgeTraversalWithLimit(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "typed-edges.db")

	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	var aliceID, bobID, charlieID NodeID
	err = db.Update(func(tx *Tx) error {
		alice, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Person"}})
		if err != nil {
			return err
		}
		bob, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Person"}})
		if err != nil {
			return err
		}
		charlie, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Person"}})
		if err != nil {
			return err
		}
		dana, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Person"}})
		if err != nil {
			return err
		}

		if _, err := tx.CreateEdge(alice.ID, bob.ID, "KNOWS", CreateEdgeOptions{}); err != nil {
			return err
		}
		if _, err := tx.CreateEdge(alice.ID, charlie.ID, "KNOWS", CreateEdgeOptions{}); err != nil {
			return err
		}
		if _, err := tx.CreateEdge(alice.ID, dana.ID, "LIKES", CreateEdgeOptions{}); err != nil {
			return err
		}
		if _, err := tx.CreateEdge(bob.ID, alice.ID, "KNOWS", CreateEdgeOptions{}); err != nil {
			return err
		}

		aliceID = alice.ID
		bobID = bob.ID
		charlieID = charlie.ID
		return nil
	})
	if err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	err = db.View(func(tx *Tx) error {
		outgoing, err := tx.GetOutgoingEdgesByType(aliceID, "KNOWS", 0)
		if err != nil {
			return err
		}
		if len(outgoing) != 2 {
			t.Fatalf("expected 2 typed outgoing edges, got %d: %#v", len(outgoing), outgoing)
		}
		targets := map[NodeID]bool{
			outgoing[0].TargetID: true,
			outgoing[1].TargetID: true,
		}
		if !targets[bobID] || !targets[charlieID] {
			t.Fatalf("unexpected typed outgoing targets: %#v", outgoing)
		}

		limited, err := tx.GetOutgoingEdgesByType(aliceID, "KNOWS", 1)
		if err != nil {
			return err
		}
		if len(limited) != 1 {
			t.Fatalf("expected 1 limited edge, got %d: %#v", len(limited), limited)
		}

		incoming, err := tx.GetIncomingEdgesByType(aliceID, "KNOWS", 0)
		if err != nil {
			return err
		}
		if len(incoming) != 1 || incoming[0].SourceID != bobID {
			t.Fatalf("unexpected typed incoming edges: %#v", incoming)
		}

		missing, err := tx.GetOutgoingEdgesByType(aliceID, "MISSING", 0)
		if err != nil {
			return err
		}
		if len(missing) != 0 {
			t.Fatalf("expected no missing typed edges, got %#v", missing)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("view graph: %v", err)
	}
}

func TestBatchInsertVectorsVectorSearchAndFTS(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "search.db")

	db, err := Open(dbPath, OpenOptions{
		Create:           true,
		EnableVectors:    true,
		VectorDimensions: 4,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	if err := db.CreateNodeFTSIndex("Document", "text"); err != nil {
		t.Fatalf("declare fts index: %v", err)
	}

	var nodeIDs []NodeID
	err = db.Update(func(tx *Tx) error {
		ids, err := tx.BatchInsertVectors("Document", [][]float32{
			{1.0, 0.0, 0.0, 0.0},
			{0.0, 1.0, 0.0, 0.0},
			{0.9, 0.1, 0.0, 0.0},
		})
		if err != nil {
			return err
		}
		nodeIDs = ids

		if err := tx.SetProperty(ids[0], "title", "Attention Is All You Need"); err != nil {
			return err
		}
		if err := tx.SetProperty(ids[0], "text", "transformer self attention neural networks"); err != nil {
			return err
		}
		if err := tx.SetProperty(ids[1], "title", "LSM Trees"); err != nil {
			return err
		}
		if err := tx.SetProperty(ids[1], "text", "log structured merge trees storage engines"); err != nil {
			return err
		}

		node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Document"}})
		if err != nil {
			return err
		}
		if err := tx.SetVector(node.ID, "embedding", []float32{0.0, 0.0, 1.0, 0.0}); err != nil {
			return err
		}
		if err := tx.SetProperty(node.ID, "text", "graph databases for ai agents"); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed search data: %v", err)
	}

	results, err := db.VectorSearch([]float32{1.0, 0.0, 0.0, 0.0}, VectorSearchOptions{K: 2})
	if err != nil {
		t.Fatalf("vector search: %v", err)
	}
	if len(results) < 2 {
		t.Fatalf("expected at least 2 vector results, got %d", len(results))
	}
	if results[0].NodeID != nodeIDs[0] {
		t.Fatalf("expected exact match first, got %d", results[0].NodeID)
	}

	ftsResults, err := db.FTSSearch("Document", "text", "transformer attention", FTSSearchOptions{Limit: 5})
	if err != nil {
		t.Fatalf("fts search: %v", err)
	}
	if len(ftsResults) == 0 {
		t.Fatalf("expected fts results")
	}
	if ftsResults[0].NodeID != nodeIDs[0] {
		t.Fatalf("expected transformer document first, got %d", ftsResults[0].NodeID)
	}

	fuzzyResults, err := db.FTSSearchFuzzy("Document", "text", "transfomer attentin", FTSSearchOptions{
		Limit:       5,
		MaxDistance: 2,
	})
	if err != nil {
		t.Fatalf("fts fuzzy search: %v", err)
	}
	if len(fuzzyResults) == 0 {
		t.Fatalf("expected fuzzy fts results")
	}
}

func TestBatchInsertCompatibilityAlias(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "compat.db")

	db, err := Open(dbPath, OpenOptions{
		Create:           true,
		EnableVectors:    true,
		VectorDimensions: 2,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	err = db.Update(func(tx *Tx) error {
		ids, err := tx.BatchInsert("Document", [][]float32{
			{1.0, 0.0},
			{0.0, 1.0},
		})
		if err != nil {
			return err
		}
		if len(ids) != 2 {
			t.Fatalf("expected 2 ids, got %d", len(ids))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("compat batch insert: %v", err)
	}
}

func TestOpenOptionsEnableVectorCompatibilityAlias(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "compat-open.db")

	db, err := Open(dbPath, OpenOptions{
		Create:           true,
		EnableVector:     true,
		VectorDimensions: 2,
	})
	if err != nil {
		t.Fatalf("open db with compatibility alias: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	err = db.Update(func(tx *Tx) error {
		node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Doc"}})
		if err != nil {
			return err
		}
		return tx.SetVector(node.ID, "embedding", []float32{1.0, 0.0})
	})
	if err != nil {
		t.Fatalf("set vector with compatibility alias: %v", err)
	}
}

func TestOpenOptionsEnableAdjacencyCache(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "adjacency-cache.db")

	db, err := Open(dbPath, OpenOptions{
		Create:               true,
		EnableAdjacencyCache: true,
	})
	if err != nil {
		t.Fatalf("open db with adjacency cache: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	var aliceID, bobID NodeID
	err = db.Update(func(tx *Tx) error {
		alice, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Person"}})
		if err != nil {
			return err
		}
		bob, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Person"}})
		if err != nil {
			return err
		}
		if _, err := tx.CreateEdge(alice.ID, bob.ID, "KNOWS", CreateEdgeOptions{}); err != nil {
			return err
		}
		aliceID = alice.ID
		bobID = bob.ID
		return nil
	})
	if err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	err = db.View(func(tx *Tx) error {
		edges, err := tx.GetOutgoingEdges(aliceID)
		if err != nil {
			return err
		}
		if len(edges) != 1 || edges[0].TargetID != bobID {
			t.Fatalf("unexpected outgoing edges: %#v", edges)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("view graph: %v", err)
	}
}

func TestQueryCache(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "cache.db")

	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	if err := db.CacheClear(); err != nil {
		t.Fatalf("cache clear on empty cache: %v", err)
	}

	stats, err := db.CacheStats()
	if err != nil {
		t.Fatalf("cache stats initially: %v", err)
	}
	if stats.Entries != 0 || stats.Hits != 0 || stats.Misses != 0 {
		t.Fatalf("unexpected initial cache stats: %#v", stats)
	}

	err = db.Update(func(tx *Tx) error {
		_, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Person"},
			Properties: map[string]Value{
				"name": "Alice",
			},
		})
		return err
	})
	if err != nil {
		t.Fatalf("seed cache test data: %v", err)
	}

	if _, err := db.Query("MATCH (n:Person) RETURN n", nil); err != nil {
		t.Fatalf("first query: %v", err)
	}
	statsAfterFirst, err := db.CacheStats()
	if err != nil {
		t.Fatalf("cache stats after first query: %v", err)
	}
	if statsAfterFirst.Misses < 1 {
		t.Fatalf("expected at least one cache miss, got %#v", statsAfterFirst)
	}

	if _, err := db.Query("MATCH (n:Person) RETURN n", nil); err != nil {
		t.Fatalf("second query: %v", err)
	}
	statsAfterSecond, err := db.CacheStats()
	if err != nil {
		t.Fatalf("cache stats after second query: %v", err)
	}
	if statsAfterSecond.Hits <= statsAfterFirst.Hits {
		t.Fatalf("expected cache hits to increase, got %#v then %#v", statsAfterFirst, statsAfterSecond)
	}

	if err := db.CacheClear(); err != nil {
		t.Fatalf("cache clear after queries: %v", err)
	}
	statsAfterClear, err := db.CacheStats()
	if err != nil {
		t.Fatalf("cache stats after clear: %v", err)
	}
	if statsAfterClear.Entries != 0 {
		t.Fatalf("expected cache entries to reset, got %#v", statsAfterClear)
	}
}

func TestBeginReadAndBeginWrite(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "tx-open.db")

	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	writeTx, err := db.BeginWrite()
	if err != nil {
		t.Fatalf("begin write: %v", err)
	}
	if writeTx.IsReadOnly() {
		t.Fatalf("begin write returned read-only transaction")
	}
	node, err := writeTx.CreateNode(CreateNodeOptions{Labels: []string{"Doc"}})
	if err != nil {
		t.Fatalf("create node in begin write: %v", err)
	}
	if err := writeTx.Commit(); err != nil {
		t.Fatalf("commit write tx: %v", err)
	}

	readTx, err := db.BeginRead()
	if err != nil {
		t.Fatalf("begin read: %v", err)
	}
	if !readTx.IsReadOnly() {
		t.Fatalf("begin read returned writable transaction")
	}
	readNode, err := readTx.GetNode(node.ID)
	if err != nil {
		t.Fatalf("get node in begin read: %v", err)
	}
	if readNode == nil {
		t.Fatalf("expected committed node to be visible in begin read")
	}
	if err := readTx.Rollback(); err != nil {
		t.Fatalf("rollback read tx: %v", err)
	}
}

func TestSecondWriterIsRejectedUntilFirstWriterEnds(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "single-writer.db")
	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	writer, err := db.BeginWrite()
	if err != nil {
		t.Fatalf("begin first writer: %v", err)
	}

	_, err = db.BeginWrite()
	var latticeErr *Error
	if !errors.As(err, &latticeErr) || latticeErr.Code != ErrorLockTimeout {
		t.Fatalf("expected lock-timeout error for second writer, got %v", err)
	}

	reader, err := db.BeginRead()
	if err != nil {
		t.Fatalf("begin reader while writer active: %v", err)
	}
	if err := reader.Rollback(); err != nil {
		t.Fatalf("rollback reader: %v", err)
	}
	if err := writer.Rollback(); err != nil {
		t.Fatalf("rollback first writer: %v", err)
	}

	nextWriter, err := db.BeginWrite()
	if err != nil {
		t.Fatalf("begin writer after rollback: %v", err)
	}
	if err := nextWriter.Rollback(); err != nil {
		t.Fatalf("rollback next writer: %v", err)
	}
}

func TestBeginCompatibilityAlias(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "begin-compat.db")

	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	readTx, err := db.Begin(true)
	if err != nil {
		t.Fatalf("begin read via compatibility alias: %v", err)
	}
	if !readTx.IsReadOnly() {
		t.Fatalf("expected compatibility begin(true) to return read-only transaction")
	}
	if err := readTx.Rollback(); err != nil {
		t.Fatalf("rollback compatibility read tx: %v", err)
	}

	writeTx, err := db.Begin(false)
	if err != nil {
		t.Fatalf("begin write via compatibility alias: %v", err)
	}
	if writeTx.IsReadOnly() {
		t.Fatalf("expected compatibility begin(false) to return writable transaction")
	}
	if err := writeTx.Rollback(); err != nil {
		t.Fatalf("rollback compatibility write tx: %v", err)
	}

	readOnlyDBPath := filepath.Join(t.TempDir(), "readonly.db")
	readOnlySeed, err := Open(readOnlyDBPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("seed read-only db: %v", err)
	}
	if err := readOnlySeed.Close(); err != nil {
		t.Fatalf("close seeded db: %v", err)
	}

	readOnlyDB, err := Open(readOnlyDBPath, OpenOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("open read-only db: %v", err)
	}
	defer func() {
		if closeErr := readOnlyDB.Close(); closeErr != nil {
			t.Fatalf("close read-only db: %v", closeErr)
		}
	}()

	if _, err := readOnlyDB.BeginWrite(); err != ErrReadOnlyDatabase {
		t.Fatalf("expected BeginWrite on read-only db to fail with ErrReadOnlyDatabase, got %v", err)
	}
	if _, err := readOnlyDB.Begin(false); err != ErrReadOnlyDatabase {
		t.Fatalf("expected Begin(false) on read-only db to fail with ErrReadOnlyDatabase, got %v", err)
	}
}

func TestEdgeFullTextSearch(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "edge-fts.db")
	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	if err := db.CreateEdgeFTSIndex("REVIEWED", "note"); err != nil {
		t.Fatalf("declare edge fts index: %v", err)
	}
	declared, err := db.HasEdgeFTSIndex("REVIEWED", "note")
	if err != nil || !declared {
		t.Fatalf("expected REVIEWED.note to be declared: %v", err)
	}

	err = db.Update(func(tx *Tx) error {
		alice, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Person"},
			Properties: map[string]Value{"name": "Alice"},
		})
		if err != nil {
			return err
		}
		paper, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Paper"},
			Properties: map[string]Value{"title": "Attention"},
		})
		if err != nil {
			return err
		}
		other, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Paper"},
			Properties: map[string]Value{"title": "Sourdough"},
		})
		if err != nil {
			return err
		}
		good, err := tx.CreateEdge(alice.ID, paper.ID, "REVIEWED", CreateEdgeOptions{})
		if err != nil {
			return err
		}
		weak, err := tx.CreateEdge(alice.ID, other.ID, "REVIEWED", CreateEdgeOptions{})
		if err != nil {
			return err
		}
		if err := tx.SetEdgeProperty(good.ID, "note", "thorough and well argued"); err != nil {
			return err
		}
		return tx.SetEdgeProperty(weak.ID, "note", "mostly about bread")
	})
	if err != nil {
		t.Fatalf("seed reviews: %v", err)
	}

	result, err := db.Query(
		"MATCH (a:Person)-[x:REVIEWED]->(p:Paper) WHERE x.note @@ 'thorough' RETURN p.title AS t",
		nil,
	)
	if err != nil {
		t.Fatalf("edge fts query: %v", err)
	}
	if len(result.Rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(result.Rows))
	}
	if got := result.Rows[0]["t"]; got != "Attention" {
		t.Fatalf("expected Attention, got %v", got)
	}
}

func TestUpdateRollsBackAfterFailedCommit(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "failed-commit.db")
	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	// A failed commit leaves the transaction open on the C side. Stand in for
	// an I/O failure by reporting one without committing.
	injected := &Error{Code: ErrorIO, Message: "injected commit failure"}
	commitTx = func(*Tx) error { return injected }
	updateErr := db.Update(func(tx *Tx) error {
		_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Lost"}})
		return err
	})
	_, queryErr := db.Query("CREATE (n:LostToo)", nil)
	commitTx = (*Tx).Commit

	if !errors.Is(updateErr, injected) {
		t.Fatalf("Update error = %v, want the commit failure", updateErr)
	}
	if !errors.Is(queryErr, injected) {
		t.Fatalf("Query error = %v, want the commit failure", queryErr)
	}

	// Had either call left its transaction open, it would still hold the
	// single writer slot and this would fail with LOCK_TIMEOUT.
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Kept"}})
		return err
	}); err != nil {
		t.Fatalf("write after failed commit: %v", err)
	}

	result, err := db.Query("MATCH (n) RETURN count(n) AS c", nil)
	if err != nil {
		t.Fatalf("count nodes: %v", err)
	}
	if got := result.Rows[0]["c"]; got != int64(1) {
		t.Fatalf("node count = %v, want 1 (only the write that committed)", got)
	}
}

// A nil value stores no property, as null does in Cypher. Up to 0.18.0
// SetProperty, SetEdgeProperty and the create calls stored it as a null.
func TestNilStoresNoProperty(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "nil-property.db")
	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	var a Node
	var edge Edge
	err = db.Update(func(tx *Tx) error {
		var err error
		a, err = tx.CreateNode(CreateNodeOptions{Labels: []string{"P"}, Properties: map[string]Value{"name": "a", "x": nil, "y": int64(1)}})
		if err != nil {
			return err
		}
		b, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"P"}, Properties: map[string]Value{"name": "b"}})
		if err != nil {
			return err
		}
		edge, err = tx.CreateEdge(a.ID, b.ID, "R", CreateEdgeOptions{Properties: map[string]Value{"w": nil, "v": int64(1)}})
		return err
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if want := (map[string]Value{"name": "a", "y": int64(1)}); !reflect.DeepEqual(a.Properties, want) {
		t.Fatalf("created node properties = %v, want %v", a.Properties, want)
	}
	if want := (map[string]Value{"v": int64(1)}); !reflect.DeepEqual(edge.Properties, want) {
		t.Fatalf("created edge properties = %v, want %v", edge.Properties, want)
	}
	before, err := db.Changes(0, 1000, 0)
	if err != nil || len(before) == 0 {
		t.Fatalf("changes = %v, %v", before, err)
	}
	after := before[len(before)-1].Sequence

	err = db.Update(func(tx *Tx) error {
		for _, err := range []error{
			tx.SetProperty(a.ID, "y", nil),
			tx.SetProperty(a.ID, "absent", nil),
			tx.SetEdgeProperty(edge.ID, "v", nil),
			tx.SetEdgeProperty(edge.ID, "absent", nil),
		} {
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("set nil: %v", err)
	}

	result, err := db.Query("MATCH (n:P {name: 'a'})-[r:R]->() RETURN properties(n) AS n, properties(r) AS r", nil)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	want := []map[string]Value{{"n": map[string]Value{"name": "a"}, "r": map[string]Value{}}}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("stored properties = %v, want %v", result.Rows, want)
	}
	records, err := db.Changes(after, 1000, 0)
	if err != nil {
		t.Fatalf("changes: %v", err)
	}
	var events []string
	for _, record := range records {
		if payload, ok := record.Payload.(map[string]Value); ok && payload["key"] != nil {
			events = append(events, record.Kind+" "+payload["key"].(string))
		}
	}
	if want := []string{"node.property_remove y", "edge.property_remove v"}; !reflect.DeepEqual(events, want) {
		t.Fatalf("property events = %v, want %v", events, want)
	}

	err = db.Update(func(tx *Tx) error { return tx.SetProperty(999999, "x", nil) })
	wantCode(t, "SetProperty(nil) on a missing node", err, ErrorNotFound)
}

func TestPackedQueryAllValueTypesAndParallelReaders(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "packed-query.db")
	db, err := Open(dbPath, OpenOptions{
		Create:           true,
		EnableVectors:    true,
		VectorDimensions: 3,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close: %v", closeErr)
		}
	}()

	var nodeID NodeID
	err = db.Update(func(tx *Tx) error {
		n, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Item"},
			Properties: map[string]Value{
				"b":      true,
				"i":      int64(-42),
				"f":      float64(3.25),
				"s":      "packed-go",
				"raw":    []byte{0xde, 0xad, 0xbe, 0xef},
				"emptyB": []byte{},
				"arr":    []Value{int64(1), "two", []Value{false}},
				"obj":    map[string]Value{"nested": int64(99), "empty": []Value{}},
			},
		})
		if err != nil {
			return err
		}
		nodeID = n.ID
		return tx.SetVector(n.ID, "embedding", []float32{1.0, 0.0, 0.0})
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}

	cypher := `MATCH (n:Item) WHERE n.s = $s
		RETURN id(n) AS nid, null AS z, n.b AS b, n.i AS i, n.f AS f,
		       n.s AS s, n.raw AS raw, n.emptyB AS emptyB,
		       n.embedding AS vec, n.arr AS arr, n.obj AS obj`

	checkResult := func(res QueryResult) {
		t.Helper()
		if len(res.Rows) != 1 {
			t.Fatalf("rows = %d, want 1", len(res.Rows))
		}
		row := res.Rows[0]
		if row["nid"] != int64(nodeID) {
			t.Fatalf("nid = %v, want %d", row["nid"], nodeID)
		}
		if row["z"] != nil {
			t.Fatalf("z = %v, want nil", row["z"])
		}
		if row["b"] != true || row["i"] != int64(-42) || row["f"] != float64(3.25) || row["s"] != "packed-go" {
			t.Fatalf("scalars mismatch: %#v", row)
		}
		if !reflect.DeepEqual(row["raw"], []byte{0xde, 0xad, 0xbe, 0xef}) {
			t.Fatalf("raw = %#v", row["raw"])
		}
		if emptyB, ok := row["emptyB"].([]byte); !ok || emptyB == nil || len(emptyB) != 0 {
			t.Fatalf("emptyB = %#v, want non-nil empty []byte", row["emptyB"])
		}
		if !reflect.DeepEqual(row["vec"], []float32{1.0, 0.0, 0.0}) {
			t.Fatalf("vec = %#v", row["vec"])
		}
		wantList := []Value{int64(1), "two", []Value{false}}
		if !reflect.DeepEqual(row["arr"], wantList) {
			t.Fatalf("arr = %#v, want %#v", row["arr"], wantList)
		}
		wantMap := map[string]Value{"nested": int64(99), "empty": []Value{}}
		if !reflect.DeepEqual(row["obj"], wantMap) {
			t.Fatalf("obj = %#v, want %#v", row["obj"], wantMap)
		}
	}

	// Verify both DB.Query (packed database FFI) and Tx.Query (packed prepared query FFI).
	dbRes, err := db.Query(cypher, map[string]Value{"s": "packed-go"})
	if err != nil {
		t.Fatalf("db.Query: %v", err)
	}
	checkResult(dbRes)

	err = db.View(func(tx *Tx) error {
		txRes, err := tx.Query(cypher, map[string]Value{"s": "packed-go"})
		if err != nil {
			return err
		}
		checkResult(txRes)
		return nil
	})
	if err != nil {
		t.Fatalf("tx.Query: %v", err)
	}

	// Parse diagnostics still surface QueryError with location from packed path.
	_, parseErr := db.Query("MATCH (n RETURN n", nil)
	var queryErr *QueryError
	if !errors.As(parseErr, &queryErr) || queryErr.Stage != QueryErrorStageParse || queryErr.Location == nil {
		t.Fatalf("parseErr = %#v, want QueryError at parse stage with location", parseErr)
	}

	// Concurrent parallel readers across goroutines.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 25; iter++ {
				res, err := db.Query(cypher, map[string]Value{"s": "packed-go"})
				if err != nil {
					errCh <- err
					return
				}
				if len(res.Rows) != 1 || res.Rows[0]["s"] != "packed-go" {
					errCh <- errors.New("unexpected parallel query row")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("parallel reader failed: %v", err)
	}
}

func TestBatchInsertNodes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "batch_nodes.db")

	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Fatalf("close db: %v", closeErr)
		}
	}()

	err = db.View(func(tx *Tx) error {
		_, batchErr := tx.BatchInsertNodes([]CreateNodeOptions{{Labels: []string{"Person"}}})
		if !errors.Is(batchErr, ErrReadOnlyTx) {
			t.Fatalf("expected ErrReadOnlyTx, got %v", batchErr)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("view check: %v", err)
	}

	var ids []NodeID
	err = db.Update(func(tx *Tx) error {
		emptyIDs, emptyErr := tx.BatchInsertNodes(nil)
		if emptyErr != nil || len(emptyIDs) != 0 {
			t.Fatalf("empty BatchInsertNodes = (%v, %v), want ([], nil)", emptyIDs, emptyErr)
		}

		specs := []CreateNodeOptions{
			{
				Labels: []string{"Person", "Admin"},
				Properties: map[string]Value{
					"uid":     1,
					"name":    "Alice",
					"tags":    []any{"core", "ops"},
					"meta":    map[string]any{"tier": 1},
					"omitted": nil,
				},
			},
			{
				Labels:     []string{"Person"},
				Properties: map[string]Value{"uid": 2, "name": "Bob", "active": true},
			},
			{},
		}
		for i := 3; i < 103; i++ {
			specs = append(specs, CreateNodeOptions{
				Labels:     []string{"Person"},
				Properties: map[string]Value{"uid": i},
			})
		}

		var batchErr error
		ids, batchErr = tx.BatchInsertNodes(specs)
		return batchErr
	})
	if err != nil {
		t.Fatalf("BatchInsertNodes update: %v", err)
	}
	if len(ids) != 103 {
		t.Fatalf("len(ids) = %d, want 103", len(ids))
	}

	err = db.View(func(tx *Tx) error {
		alice, getErr := tx.GetNode(ids[0])
		if getErr != nil {
			return getErr
		}
		if alice == nil || len(alice.Labels) != 2 || alice.Labels[0] != "Person" || alice.Labels[1] != "Admin" {
			t.Fatalf("unexpected alice labels: %#v", alice)
		}
		if _, hasNull := alice.Properties["omitted"]; hasNull {
			t.Fatalf("nil property should have been omitted: %#v", alice.Properties)
		}
		if alice.Properties["name"] != "Alice" || alice.Properties["uid"] != int64(1) {
			t.Fatalf("unexpected alice properties: %#v", alice.Properties)
		}

		unlabeled, getErr := tx.GetNode(ids[2])
		if getErr != nil {
			return getErr
		}
		if unlabeled == nil || len(unlabeled.Labels) != 0 || len(unlabeled.Properties) != 0 {
			t.Fatalf("unexpected unlabeled node: %#v", unlabeled)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify BatchInsertNodes: %v", err)
	}
}
