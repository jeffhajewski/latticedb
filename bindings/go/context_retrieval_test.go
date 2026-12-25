package latticedb

import (
	"strings"
	"testing"
)

func TestPersonalizedPageRankAndRetrieveContext(t *testing.T) {
	db, err := Open(":memory:", OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	if err := db.CreateNodeFTSIndex("Memory", "text"); err != nil {
		t.Fatalf("create fts index: %v", err)
	}
	if err := db.CreateNodeVectorIndex("Memory", "emb", 4, VectorIndexOptions{
		Metric: VectorMetricCosine,
	}); err != nil {
		t.Fatalf("create vector index: %v", err)
	}

	var seedA, seedB, bridge, hub NodeID
	var oldMem, curMem, adr NodeID

	err = db.Update(func(tx *Tx) error {
		nA, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Concept"}})
		if err != nil {
			return err
		}
		nB, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Concept"}})
		if err != nil {
			return err
		}
		nBridge, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Bridge"}})
		if err != nil {
			return err
		}
		nHub, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Hub"}})
		if err != nil {
			return err
		}
		seedA, seedB, bridge, hub = nA.ID, nB.ID, nBridge.ID, nHub.ID

		if _, err := tx.CreateEdge(seedA, bridge, "RELATES_TO", CreateEdgeOptions{}); err != nil {
			return err
		}
		if _, err := tx.CreateEdge(seedB, bridge, "RELATES_TO", CreateEdgeOptions{}); err != nil {
			return err
		}
		if _, err := tx.CreateEdge(seedA, hub, "MENTIONS", CreateEdgeOptions{}); err != nil {
			return err
		}
		if _, err := tx.CreateEdge(seedB, hub, "MENTIONS", CreateEdgeOptions{}); err != nil {
			return err
		}
		for i := 0; i < 35; i++ {
			noise, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Noise"}})
			if err != nil {
				return err
			}
			if _, err := tx.CreateEdge(hub, noise.ID, "MENTIONS", CreateEdgeOptions{}); err != nil {
				return err
			}
		}

		// Snapshot PPR inside active write transaction
		inTx, err := tx.PersonalizedPageRank([]NodeID{seedA, seedB}, PPROptions{
			MaxHops:      2,
			MaxResults:   10,
			PenalizeHubs: true,
		})
		if err != nil {
			return err
		}
		if len(inTx) < 4 {
			t.Fatalf("expected >= 4 PPR results in tx, got %d", len(inTx))
		}

		om, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Memory"},
			Properties: map[string]Value{
				"text":       "Gateway Atlas uses Nginx for ingress routing",
				"valid_from": int64(1000),
				"valid_to":   int64(2000),
			},
		})
		if err != nil {
			return err
		}
		oldMem = om.ID
		if err := tx.SetVector(oldMem, "emb", []float32{1.0, 0.1, 0.0, 0.0}); err != nil {
			return err
		}

		cm, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Memory"},
			Properties: map[string]Value{
				"text":       "Gateway Atlas moved ingress routing config to LatticeDB",
				"valid_from": int64(2000),
			},
		})
		if err != nil {
			return err
		}
		curMem = cm.ID
		if err := tx.SetVector(curMem, "emb", []float32{0.95, 0.2, 0.0, 0.0}); err != nil {
			return err
		}

		doc, err := tx.CreateNode(CreateNodeOptions{
			Labels: []string{"Decision"},
			Properties: map[string]Value{
				"title": "ADR-88 Embedded Control Plane",
			},
		})
		if err != nil {
			return err
		}
		adr = doc.ID

		_, err = tx.CreateEdge(curMem, adr, "BACKED_BY", CreateEdgeOptions{
			Properties: map[string]Value{"confidence": 0.96},
		})
		return err
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}

	ranked, err := db.PersonalizedPageRank([]NodeID{seedA, seedB}, PPROptions{
		Damping:      0.85,
		Epsilon:      1e-5,
		MaxHops:      2,
		MaxResults:   10,
		PenalizeHubs: true,
	})
	if err != nil {
		t.Fatalf("ppr: %v", err)
	}
	scores := map[NodeID]float64{}
	for _, item := range ranked {
		scores[item.NodeID] = item.Score
	}
	if scores[bridge] <= scores[hub] {
		t.Fatalf("expected bridge score (%f) > hub score (%f)", scores[bridge], scores[hub])
	}

	ctx, err := db.RetrieveContext(ContextOptions{
		Query:       "Gateway Atlas ingress",
		QueryVector: []float32{1.0, 0.15, 0.0, 0.0},
		MaxHops:     2,
		MaxNodes:    10,
		MaxTokens:   500,
		ActiveOnly:  true,
	})
	if err != nil {
		t.Fatalf("retrieve context: %v", err)
	}

	seen := map[NodeID]bool{}
	for _, n := range ctx.Nodes {
		seen[n.ID] = true
	}
	if seen[oldMem] {
		t.Fatalf("expected oldMem excluded by ActiveOnly")
	}
	if !seen[curMem] || !seen[adr] {
		t.Fatalf("expected curMem and adr in retrieved context, got %+v", seen)
	}
	if len(ctx.Edges) != 1 || ctx.Edges[0].Type != "BACKED_BY" {
		t.Fatalf("expected BACKED_BY connecting edge, got %+v", ctx.Edges)
	}
	if !strings.Contains(ctx.Text, "ADR-88 Embedded Control Plane") {
		t.Fatalf("expected rendered prompt text to contain ADR title, got: %s", ctx.Text)
	}

	asOf := int64(1500)
	past, err := db.RetrieveContext(ContextOptions{
		Query:   "Gateway Atlas",
		AsOfMS:  &asOf,
		MaxHops: 2,
	})
	if err != nil {
		t.Fatalf("past retrieve context: %v", err)
	}
	pastSeen := map[NodeID]bool{}
	for _, n := range past.Nodes {
		pastSeen[n.ID] = true
	}
	if !pastSeen[oldMem] || pastSeen[curMem] {
		t.Fatalf("unexpected point-in-time nodes: %+v", pastSeen)
	}
}
