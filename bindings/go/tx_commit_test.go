package latticedb

import (
	"errors"
	"path/filepath"
	"testing"
)

func wantCode(t *testing.T, what string, err error, code ErrorCode) {
	t.Helper()
	var latticeErr *Error
	if !errors.As(err, &latticeErr) || latticeErr.Code != code {
		t.Fatalf("%s = %v, want error code %d", what, err, code)
	}
}

func TestCommitThatReportsTxnAbortedEndsTheTransaction(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "v5-aborted-commit.db"), OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	tx, err := db.BeginWrite()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	// Retire the native handle behind tx's back through a second wrapper of the
	// same handle, so tx's own commit gets TXN_ABORTED from the C side.
	alias := *tx.raw
	if err := alias.Commit(); err != nil {
		t.Fatalf("commit through alias: %v", err)
	}

	wantCode(t, "commit of a retired handle", tx.Commit(), ErrorTxnAborted)
	if tx.IsActive() {
		t.Fatal("transaction still active after its commit reported TXN_ABORTED")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback after TXN_ABORTED commit = %v, want nil", err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrInactiveTx) {
		t.Fatalf("second commit = %v, want ErrInactiveTx", err)
	}
}

func TestUpdateAndViewRollbackOnPanic(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "panic-rollback.db"), OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	var panickedWriteTx *Tx
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected Update panic to propagate")
			}
		}()
		_ = db.Update(func(tx *Tx) error {
			panickedWriteTx = tx
			if _, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Panicked"}}); err != nil {
				t.Fatalf("create node before panic: %v", err)
			}
			panic("boom in Update")
		})
	}()
	if panickedWriteTx == nil || panickedWriteTx.IsActive() {
		t.Fatal("expected panicked Update transaction to be rolled back and inactive")
	}

	// Write lock must be released and uncommitted node must be rolled back.
	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Healthy"}})
		return err
	}); err != nil {
		t.Fatalf("Update after panicked Update failed: %v", err)
	}

	var panickedReadTx *Tx
	var panickedCount int
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected View panic to propagate")
			}
		}()
		_ = db.View(func(tx *Tx) error {
			panickedReadTx = tx
			res, err := tx.Query("MATCH (n:Panicked) RETURN n", nil)
			if err != nil {
				t.Fatalf("query panicked nodes: %v", err)
			}
			panickedCount = len(res.Rows)
			panic("boom in View")
		})
	}()
	if panickedReadTx == nil || panickedReadTx.IsActive() {
		t.Fatal("expected panicked View transaction to be rolled back and inactive")
	}
	if panickedCount != 0 {
		t.Fatalf("panicked Update committed %d nodes, want 0", panickedCount)
	}
}
