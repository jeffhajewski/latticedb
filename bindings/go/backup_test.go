package latticedb

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func backupErrorHasCode(err error, want ErrorCode) bool {
	var lerr *Error
	return errors.As(err, &lerr) && lerr.Code == want
}

func TestOnlineBackupConcurrentReadersAndConflicts(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "source.ltdb")
	dstPath := filepath.Join(dir, "backup.ltdb")

	db, err := Open(srcPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	if err := db.SetAutoCheckpoint(0, 0); err != nil {
		t.Fatalf("set auto checkpoint: %v", err)
	}
	if err := db.CreateNodeFTSIndex("Doc", "body"); err != nil {
		t.Fatalf("create fts index: %v", err)
	}
	if err := db.CreateNodeVectorIndex("Doc", "emb", 4, VectorIndexOptions{
		Metric: VectorMetricCosine,
	}); err != nil {
		t.Fatalf("create vector index: %v", err)
	}

	for i := 0; i < 40; i++ {
		if err := db.Update(func(tx *Tx) error {
			node, err := tx.CreateNode(CreateNodeOptions{
				Labels: []string{"Doc"},
				Properties: map[string]Value{
					"seq":  int64(i),
					"body": "concurrent online backup document",
				},
			})
			if err != nil {
				return err
			}
			return tx.SetVector(node.ID, "emb", []float32{float32((i % 5) + 1), 0.5, 0.25, 0.125})
		}); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	// Active write transaction rejects backup with ErrorLockTimeout.
	wtx, err := db.BeginWrite()
	if err != nil {
		t.Fatalf("begin write: %v", err)
	}
	if _, err := db.Backup(dstPath); !backupErrorHasCode(err, ErrorLockTimeout) {
		_ = wtx.Rollback()
		t.Fatalf("backup during write tx err = %v, want ErrorLockTimeout", err)
	}
	if err := wtx.Rollback(); err != nil {
		t.Fatalf("rollback write: %v", err)
	}

	// Empty and same-path destinations fail with ErrorInvalidArg.
	if _, err := db.Backup(""); !backupErrorHasCode(err, ErrorInvalidArg) {
		t.Fatalf("empty dest err = %v, want ErrorInvalidArg", err)
	}
	if _, err := db.Backup(srcPath); !backupErrorHasCode(err, ErrorInvalidArg) {
		t.Fatalf("same-path dest err = %v, want ErrorInvalidArg", err)
	}

	// Active read-only transaction + concurrent goroutine readers run freely during Backup.
	rtx, err := db.BeginRead()
	if err != nil {
		t.Fatalf("begin read: %v", err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	probe := []float32{1.0, 0.5, 0.25, 0.125}

	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				res, qerr := db.Query("MATCH (d:Doc) RETURN count(d) AS cnt", nil)
				if qerr != nil {
					errCh <- qerr
					return
				}
				if len(res.Rows) != 1 || res.Rows[0]["cnt"] != int64(40) {
					errCh <- errors.New("unexpected doc count during concurrent backup")
					return
				}
				hits, verr := db.VectorSearchIndex("Doc", "emb", probe, VectorSearchOptions{K: 5})
				if verr != nil {
					errCh <- verr
					return
				}
				if len(hits) != 5 {
					errCh <- errors.New("unexpected vector hit count during concurrent backup")
					return
				}
			}
		}()
	}

	stats, backupErr := db.Backup(dstPath)
	stop.Store(true)
	wg.Wait()
	close(errCh)

	if err := rtx.Rollback(); err != nil {
		t.Fatalf("rollback read: %v", err)
	}
	if backupErr != nil {
		t.Fatalf("backup: %v", backupErr)
	}
	for rerr := range errCh {
		t.Fatalf("concurrent reader error: %v", rerr)
	}

	if stats.BytesCopied == 0 || stats.PagesCopied == 0 || stats.Duration < 0 {
		t.Fatalf("unexpected backup stats: %+v", stats)
	}

	// Post-backup mutation does not leak into the snapshot.
	commitOneItem(t, db, 999)

	// Standalone backup has no -wal file prior to reopen.
	if _, err := os.Stat(dstPath + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no -wal file alongside standalone backup, stat err = %v", err)
	}

	restored, err := Open(dstPath, OpenOptions{})
	if err != nil {
		t.Fatalf("open backup: %v", err)
	}
	defer restored.Close()

	ids, err := restored.GetNodesByLabel("Doc")
	if err != nil || len(ids) != 40 {
		t.Fatalf("restored Doc nodes = %d (err=%v), want 40", len(ids), err)
	}
	exists, err := restored.HasNodeVectorIndex("Doc", "emb")
	if err != nil || !exists {
		t.Fatalf("restored HasNodeVectorIndex = %v, %v", exists, err)
	}
	vhits, err := restored.VectorSearchIndex("Doc", "emb", probe, VectorSearchOptions{K: 5})
	if err != nil || len(vhits) != 5 {
		t.Fatalf("restored VectorSearchIndex = %d, %v", len(vhits), err)
	}
	fhits, err := restored.FTSSearch("Doc", "body", "backup", FTSSearchOptions{Limit: 10})
	if err != nil || len(fhits) != 10 {
		t.Fatalf("restored FTSSearch = %d, %v", len(fhits), err)
	}
}
