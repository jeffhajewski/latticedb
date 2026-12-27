package latticedb_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	latticedb "github.com/jeffhajewski/latticedb/bindings/go"
	latticeembedding "github.com/jeffhajewski/latticedb/bindings/go/embedding"
)

func TestEmbeddingPackageHashAndClientLifecycle(t *testing.T) {
	v1, err := latticeembedding.Hash("hello world", 16)
	if err != nil {
		t.Fatalf("hash embed v1: %v", err)
	}
	v2, err := latticeembedding.Hash("hello world", 16)
	if err != nil {
		t.Fatalf("hash embed v2: %v", err)
	}
	v3, err := latticeembedding.Hash("different text", 16)
	if err != nil {
		t.Fatalf("hash embed v3: %v", err)
	}

	if len(v1) != 16 {
		t.Fatalf("unexpected embedding length: %d", len(v1))
	}
	if !reflect.DeepEqual(v1, v2) {
		t.Fatalf("expected deterministic hash embeddings")
	}
	if reflect.DeepEqual(v1, v3) {
		t.Fatalf("expected different inputs to produce different embeddings")
	}

	var client latticeembedding.Client
	if err := client.Close(); err != nil {
		t.Fatalf("close zero client: %v", err)
	}
	if _, err := client.Embed("hello"); err == nil {
		t.Fatalf("expected embed on closed client to fail")
	}
}

func TestDeprecatedEmbeddingCompatibilityAliases(t *testing.T) {
	v1, err := latticedb.HashEmbed("hello world", 8)
	if err != nil {
		t.Fatalf("hash embed via deprecated alias: %v", err)
	}
	v2, err := latticeembedding.Hash("hello world", 8)
	if err != nil {
		t.Fatalf("hash embed via preferred package: %v", err)
	}
	if !reflect.DeepEqual(v1, v2) {
		t.Fatalf("deprecated hash alias diverged from preferred package")
	}

	var client latticedb.EmbeddingClient
	if err := client.Close(); err != nil {
		t.Fatalf("close zero client via deprecated alias: %v", err)
	}
	if _, err := client.Embed("hello"); err == nil {
		t.Fatalf("expected embed on closed deprecated alias client to fail")
	}

	emptyScores, err := latticeembedding.NativeRerank("hello", nil, "")
	if err != nil {
		t.Fatalf("empty NativeRerank: %v", err)
	}
	if len(emptyScores) != 0 {
		t.Fatalf("expected 0 scores, got %d", len(emptyScores))
	}
}

func TestIndexDirectory(t *testing.T) {
	tmp := t.TempDir()
	vault := filepath.Join(tmp, "vault")
	if err := os.MkdirAll(filepath.Join(vault, "src"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vault, "README.md"), []byte("# Indexer\nUses `RunPipeline`.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vault, "src", "pipe.go"), []byte("package src\n\nfunc RunPipeline() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, err := latticedb.Open(filepath.Join(tmp, "idx.ltdb"), latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	st1, err := db.IndexDirectory(vault, latticedb.IndexOptions{UseHashEmbed: true, HashEmbedDims: 64})
	if err != nil {
		t.Fatalf("IndexDirectory pass 1: %v", err)
	}
	if st1.FilesAdded != 2 || st1.SymbolsCreated != 1 {
		t.Fatalf("unexpected pass 1 stats: %+v", st1)
	}

	st2, err := db.IndexDirectory(vault, latticedb.IndexOptions{UseHashEmbed: true, HashEmbedDims: 64})
	if err != nil {
		t.Fatalf("IndexDirectory pass 2: %v", err)
	}
	if st2.FilesUnchanged != 2 || st2.FilesAdded != 0 {
		t.Fatalf("unexpected pass 2 stats: %+v", st2)
	}
}
