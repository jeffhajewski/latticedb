package latticedb

import (
	"strings"
	"testing"
)

func TestAutoEmbedderBackfillSyncRemovalAndNoLoop(t *testing.T) {
	db, err := Open(":memory:", OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	var calls []string
	embed := func(text string) ([]float32, error) {
		calls = append(calls, text)
		lower := strings.ToLower(text)
		if strings.Contains(lower, "graph") {
			return []float32{1, 0, 0, 0}, nil
		}
		if strings.Contains(lower, "vector") {
			return []float32{0, 1, 0, 0}, nil
		}
		return []float32{0, 0, 1, 0}, nil
	}

	var n1 NodeID
	err = db.Update(func(tx *Tx) error {
		node, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Article"},
			Properties: map[string]Value{"title": "Graph Storage", "body": "Fast pages"},
		})
		if err != nil {
			return err
		}
		n1 = node.ID
		return nil
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}

	pipeline, err := db.AutoEmbed(AutoEmbedderOptions{
		Label:            "Article",
		SourceProperties: []string{"title", "body"},
		VectorProperty:   "body_vec",
		Dimensions:       4,
		Embedder:         embed,
	})
	if err != nil {
		t.Fatalf("auto embed: %v", err)
	}

	hasIdx, err := db.HasNodeVectorIndex("Article", "body_vec")
	if err != nil || !hasIdx {
		t.Fatalf("expected auto-created scoped vector index, err=%v", err)
	}

	nBackfilled, err := pipeline.Backfill(false)
	if err != nil || nBackfilled != 1 {
		t.Fatalf("expected 1 backfilled node, got %d, err=%v", nBackfilled, err)
	}
	nRepeat, err := pipeline.Backfill(false)
	if err != nil || nRepeat != 0 {
		t.Fatalf("expected 0 repeat backfill, got %d, err=%v", nRepeat, err)
	}

	if _, err := pipeline.Drain(0); err != nil {
		t.Fatalf("initial drain: %v", err)
	}
	calls = nil

	var n2 NodeID
	err = db.Update(func(tx *Tx) error {
		node, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Article"},
			Properties: map[string]Value{"title": "Vector Engine", "body": "Scoped HNSW"},
		})
		if err != nil {
			return err
		}
		n2 = node.ID
		return nil
	})
	if err != nil {
		t.Fatalf("insert n2: %v", err)
	}

	if _, err := pipeline.Drain(0); err != nil {
		t.Fatalf("drain n2: %v", err)
	}
	if len(calls) != 1 || calls[0] != "Vector Engine\n\nScoped HNSW" {
		t.Fatalf("unexpected embed calls: %+v", calls)
	}

	// Drain again: pipeline's own body_vec write must NOT re-trigger embedding!
	calls = nil
	if _, err := pipeline.Drain(0); err != nil {
		t.Fatalf("second drain: %v", err)
	}
	if len(calls) != 0 {
		t.Fatalf("expected 0 feedback-loop calls, got %+v", calls)
	}

	hits, err := db.VectorSearch([]float32{0, 1, 0, 0}, VectorSearchOptions{
		K:        2,
		Label:    "Article",
		Property: "body_vec",
	})
	if err != nil || len(hits) == 0 || hits[0].NodeID != n2 {
		t.Fatalf("expected n2 top hit, got %+v, err=%v", hits, err)
	}

	// Clearing source properties removes the stale vector
	err = db.Update(func(tx *Tx) error {
		if err := tx.SetProperty(n2, "title", nil); err != nil {
			return err
		}
		return tx.SetProperty(n2, "body", nil)
	})
	if err != nil {
		t.Fatalf("clear props: %v", err)
	}
	if _, err := pipeline.Drain(0); err != nil {
		t.Fatalf("drain clear: %v", err)
	}

	err = db.View(func(tx *Tx) error {
		_, ok2, err := tx.GetVector(n2, "body_vec")
		if err != nil {
			return err
		}
		if ok2 {
			t.Fatalf("expected n2 vector removed")
		}
		_, ok1, err := tx.GetVector(n1, "body_vec")
		if err != nil {
			return err
		}
		if !ok1 {
			t.Fatalf("expected n1 vector retained")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify view: %v", err)
	}
}
