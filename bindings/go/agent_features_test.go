package latticedb_test

import (
	"path/filepath"
	"testing"

	latticedb "github.com/jeffhajewski/latticedb/bindings/go"
)

func TestResolveEntityBatchInsertEdgesAndRecencyContext(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "agent_features.ltdb")
	db, err := latticedb.Open(dbPath, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.CreateNodePropertyIndex("Entity", "name"); err != nil {
		t.Fatalf("CreateNodePropertyIndex failed: %v", err)
	}
	if err := db.CreateNodeFTSIndex("Entity", "name"); err != nil {
		t.Fatalf("CreateNodeFTSIndex failed: %v", err)
	}
	if err := db.CreateNodeFTSIndex("Memory", "text"); err != nil {
		t.Fatalf("CreateNodeFTSIndex Memory failed: %v", err)
	}

	const dayMS = int64(86_400_000)
	nowMS := 100 * dayMS
	var freshMemID latticedb.NodeID

	err = db.Update(func(tx *latticedb.Tx) error {
		pg, err := tx.ResolveEntity(latticedb.ResolveEntityOptions{
			Label: "Entity",
			Name:  "PostgreSQL",
		})
		if err != nil {
			return err
		}
		if !pg.Created || pg.MatchKind != latticedb.EntityMatchCreated {
			t.Fatalf("expected PostgreSQL created, got %+v", pg)
		}

		fuzzy, err := tx.ResolveEntity(latticedb.ResolveEntityOptions{
			Label: "Entity",
			Name:  "PostgrSQL",
		})
		if err != nil {
			return err
		}
		if fuzzy.Created || fuzzy.NodeID != pg.NodeID || fuzzy.MatchKind != latticedb.EntityMatchFuzzy {
			t.Fatalf("expected fuzzy match on PostgreSQL, got %+v", fuzzy)
		}

		aliasHit, err := tx.ResolveEntity(latticedb.ResolveEntityOptions{
			Label: "Entity",
			Name:  "PostgrSQL",
		})
		if err != nil {
			return err
		}
		if aliasHit.NodeID != pg.NodeID || aliasHit.MatchKind != latticedb.EntityMatchAlias {
			t.Fatalf("expected recorded alias hit, got %+v", aliasHit)
		}

		lt, err := tx.ResolveEntity(latticedb.ResolveEntityOptions{
			Label: "Entity",
			Name:  "LatticeDB",
		})
		if err != nil {
			return err
		}

		edgeIDs, err := tx.BatchInsertEdges([]latticedb.BatchEdgeSpec{
			{
				SourceID:   lt.NodeID,
				TargetID:   pg.NodeID,
				Type:       "BENCHMARKED_AGAINST",
				Properties: map[string]latticedb.Value{"speedup": 3.45, "omitted": nil},
			},
			{
				SourceID: pg.NodeID,
				TargetID: lt.NodeID,
				Type:     "INSPIRES",
			},
		})
		if err != nil {
			return err
		}
		if len(edgeIDs) != 2 {
			t.Fatalf("expected 2 edge IDs, got %d", len(edgeIDs))
		}

		memIDs, err := tx.BatchInsertNodes([]latticedb.CreateNodeOptions{
			{
				Labels: []string{"Memory"},
				Properties: map[string]latticedb.Value{
					"text":       "GraphRAG local PPR ranking specification",
					"valid_from": nowMS - 30*dayMS,
					"importance": 0.1,
				},
			},
			{
				Labels: []string{"Memory"},
				Properties: map[string]latticedb.Value{
					"text":       "GraphRAG local PPR ranking specification v2",
					"valid_from": nowMS,
					"importance": 2.0,
				},
			},
		})
		if err != nil {
			return err
		}
		freshMemID = memIDs[1]
		return nil
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	ctxRes, err := db.RetrieveContext(latticedb.ContextOptions{
		Query:              "GraphRAG local PPR ranking",
		RecencyHalfLifeMS:  uint64(2 * dayMS),
		ReferenceTimeMS:    &nowMS,
		ImportanceProperty: "importance",
		ImportanceWeight:   1.0,
	})
	if err != nil {
		t.Fatalf("RetrieveContext failed: %v", err)
	}
	if len(ctxRes.Nodes) != 2 {
		t.Fatalf("expected 2 context nodes, got %d", len(ctxRes.Nodes))
	}
	if ctxRes.Nodes[0].ID != freshMemID {
		t.Fatalf("expected fresh memory %d ranked first, got %d", freshMemID, ctxRes.Nodes[0].ID)
	}
}
