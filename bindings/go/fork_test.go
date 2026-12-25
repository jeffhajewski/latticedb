package latticedb

import (
	"path/filepath"
	"testing"
)

func TestDatabaseForkMemoryAndDiskCOW(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "parent.lattice")
	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	err = db.Update(func(tx *Tx) error {
		for i := 0; i < 20; i++ {
			if _, err := tx.CreateNode(CreateNodeOptions{
				Labels:     []string{"Doc"},
				Properties: map[string]Value{"ver": int64(1), "idx": int64(i)},
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("populate: %v", err)
	}

	forkA, err := db.Fork()
	if err != nil {
		t.Fatalf("forkA: %v", err)
	}
	defer forkA.Close()

	forkB, err := forkA.Fork()
	if err != nil {
		t.Fatalf("forkB: %v", err)
	}
	defer forkB.Close()

	if _, err := db.Query("MATCH (d:Doc) SET d.ver = 2", nil); err != nil {
		t.Fatalf("parent mutate: %v", err)
	}
	if _, err := db.Checkpoint(CheckpointTruncate); err != nil {
		t.Fatalf("parent checkpoint: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("parent close: %v", err)
	}

	if _, err := forkA.Query("CREATE (:Doc {ver: 99, idx: 99})", nil); err != nil {
		t.Fatalf("forkA mutate: %v", err)
	}
	resA, err := forkA.Query("MATCH (d:Doc) WHERE d.ver = 1 RETURN count(d) AS c", nil)
	if err != nil {
		t.Fatalf("forkA query: %v", err)
	}
	if resA.Rows[0]["c"] != int64(20) {
		t.Fatalf("expected 20 v1 docs in forkA, got %v", resA.Rows[0]["c"])
	}

	resB, err := forkB.Query("MATCH (d:Doc) RETURN count(d) AS c", nil)
	if err != nil {
		t.Fatalf("forkB query: %v", err)
	}
	if resB.Rows[0]["c"] != int64(20) {
		t.Fatalf("expected 20 docs in forkB, got %v", resB.Rows[0]["c"])
	}

	roDB, err := Open(dbPath, OpenOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("open ro: %v", err)
	}
	defer roDB.Close()

	sandbox, err := roDB.Fork()
	if err != nil {
		t.Fatalf("ro fork: %v", err)
	}
	defer sandbox.Close()

	if _, err := sandbox.Query("CREATE (:Doc {ver: 3, idx: 300})", nil); err != nil {
		t.Fatalf("sandbox write: %v", err)
	}
	roRes, err := roDB.Query("MATCH (d:Doc) RETURN count(d) AS c", nil)
	if err != nil {
		t.Fatalf("ro query: %v", err)
	}
	if roRes.Rows[0]["c"] != int64(20) {
		t.Fatalf("expected roDB untouched at 20 docs, got %v", roRes.Rows[0]["c"])
	}
}
