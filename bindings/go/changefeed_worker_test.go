package latticedb

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestChangefeedWorkerDurableResumeAndLoopPrevention(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "worker.db")
	db, err := Open(dbPath, OpenOptions{
		Create:           true,
		EnableVectors:    true,
		VectorDimensions: 3,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	var a1 Node
	err = db.Update(func(tx *Tx) error {
		var err error
		a1, err = tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Article"},
			Properties: map[string]Value{"body": "Reactive Go enrichment"},
		})
		if err != nil {
			return err
		}
		_, err = tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"User"},
			Properties: map[string]Value{"body": "Filtered out by label"},
		})
		return err
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}

	var processed []NodeID
	enrich := func(events []StreamRecord, tx *Tx) error {
		for _, ev := range events {
			payload := ev.Payload.(map[string]Value)
			nid := NodeID(uint64(payload["node_id"].(int64)))
			processed = append(processed, nid)
			if err := tx.SetProperty(nid, "summary", fmt.Sprintf("enriched-%d", nid)); err != nil {
				return err
			}
			if err := tx.SetVector(nid, "embedding", []float32{1, 0, 0}); err != nil {
				return err
			}
		}
		return nil
	}

	worker1, err := NewChangefeedWorker(db, ChangefeedWorkerOptions{
		Consumer:         "go-enricher",
		Labels:           []string{"Article"},
		Properties:       []string{"body"},
		IgnoreProperties: []string{"summary"},
	}, enrich)
	if err != nil {
		t.Fatalf("new worker1: %v", err)
	}

	n, err := worker1.Step(0)
	if err != nil || n != 1 {
		t.Fatalf("step 1 = (%d, %v), want (1, nil)", n, err)
	}
	if len(processed) != 1 || processed[0] != a1.ID {
		t.Fatalf("processed = %v, want [%d]", processed, a1.ID)
	}
	firstOffset, err := worker1.CurrentOffset()
	if err != nil || firstOffset == 0 {
		t.Fatalf("offset = (%d, %v), want > 0", firstOffset, err)
	}

	// Enrichment wrote `summary`, which is skipped on the next Step while offset advances.
	n, err = worker1.Step(0)
	if err != nil || n != 0 {
		t.Fatalf("step 2 = (%d, %v), want (0, nil)", n, err)
	}
	secondOffset, err := worker1.CurrentOffset()
	if err != nil || secondOffset <= firstOffset {
		t.Fatalf("offset = %d, want > %d", secondOffset, firstOffset)
	}

	// Restart with a second worker instance sharing the consumer offset.
	var a2 Node
	if err := db.Update(func(tx *Tx) error {
		var err error
		a2, err = tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Article"},
			Properties: map[string]Value{"body": "Second article"},
		})
		return err
	}); err != nil {
		t.Fatalf("seed a2: %v", err)
	}

	worker2, err := NewChangefeedWorker(db, ChangefeedWorkerOptions{
		Consumer:         "go-enricher",
		Labels:           []string{"Article"},
		Properties:       []string{"body"},
		IgnoreProperties: []string{"summary"},
	}, enrich)
	if err != nil {
		t.Fatalf("new worker2: %v", err)
	}

	drained, err := worker2.Drain(0)
	if err != nil || drained != 1 {
		t.Fatalf("drain = (%d, %v), want (1, nil)", drained, err)
	}
	if len(processed) != 2 || processed[1] != a2.ID {
		t.Fatalf("processed = %v, want [%d %d]", processed, a1.ID, a2.ID)
	}
}

func TestChangefeedWorkerRollbackOnHandlerError(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "rollback.db")
	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	var node Node
	if err := db.Update(func(tx *Tx) error {
		var err error
		node, err = tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"Task"},
			Properties: map[string]Value{"title": "work"},
		})
		return err
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	boom := errors.New("handler boom")
	worker, err := NewChangefeedWorker(db, ChangefeedWorkerOptions{
		Consumer: "rollback-go",
	}, func(_ []StreamRecord, tx *Tx) error {
		if err := tx.SetProperty(node.ID, "enriched", true); err != nil {
			return err
		}
		return boom
	})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}

	if _, err := worker.Step(0); !errors.Is(err, boom) {
		t.Fatalf("step err = %v, want %v", err, boom)
	}
	if _, ok, err := db.GetStreamOffset(ChangesStream, "rollback-go"); err != nil || ok {
		t.Fatalf("offset should not exist after rollback: ok=%v err=%v", ok, err)
	}
	if err := db.View(func(tx *Tx) error {
		fetched, err := tx.GetNode(node.ID)
		if err != nil {
			return err
		}
		if _, exists := fetched.Properties["enriched"]; exists {
			t.Fatalf("enriched property committed despite error")
		}
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
}

func TestChangefeedWorkerTrimmedResetAndRunContext(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "trimmed.db")
	db, err := Open(dbPath, OpenOptions{
		Create:              true,
		ChangefeedRetention: "last:4",
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	commitNodes(t, db, 1)

	strictWorker, err := NewChangefeedWorker(db, ChangefeedWorkerOptions{
		Consumer:  "trim-go",
		Kinds:     []string{"node.insert"},
		OnTrimmed: OnTrimmedError,
	}, func([]StreamRecord, *Tx) error { return nil })
	if err != nil {
		t.Fatalf("strict worker: %v", err)
	}
	if n, err := strictWorker.Step(0); err != nil || n != 1 {
		t.Fatalf("strict step = (%d, %v)", n, err)
	}

	commitNodes(t, db, 5)
	if removed, err := db.TrimChangefeed(); err != nil || removed == 0 {
		t.Fatalf("trim = (%d, %v)", removed, err)
	}

	if _, err := strictWorker.Step(0); !errors.Is(err, ErrChangesTrimmed) {
		t.Fatalf("expected ErrChangesTrimmed, got %v", err)
	}

	var count atomic.Int64
	resetWorker, err := NewChangefeedWorker(db, ChangefeedWorkerOptions{
		Consumer:    "trim-go",
		Kinds:       []string{"node.insert"},
		OnTrimmed:   OnTrimmedReset,
		PollTimeout: 25 * time.Millisecond,
	}, func(events []StreamRecord, _ *Tx) error {
		count.Add(int64(len(events)))
		return nil
	})
	if err != nil {
		t.Fatalf("reset worker: %v", err)
	}

	if drained, err := resetWorker.Drain(0); err != nil || drained < 1 {
		t.Fatalf("drain after reset = (%d, %v)", drained, err)
	}

	before := count.Load()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- resetWorker.Run(ctx)
	}()

	commitNodes(t, db, 1)
	deadline := time.Now().Add(2 * time.Second)
	for count.Load() <= before && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	runErr := <-done
	if !errors.Is(runErr, context.Canceled) {
		t.Fatalf("runErr = %v, want context.Canceled", runErr)
	}
	if count.Load() != before+1 {
		t.Fatalf("count = %d, want %d", count.Load(), before+1)
	}
}
