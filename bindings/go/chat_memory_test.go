package latticedb_test

import (
	"os"
	"path/filepath"
	"testing"

	latticedb "github.com/jeffhajewski/latticedb/bindings/go"
)

func TestChatMemoryTemporalAsOfIndexDirectoryAndRunCLI(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "chat_and_index.ltdb")
	db, err := latticedb.Open(dbPath, latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	chat, err := latticedb.NewChatMemory(db, latticedb.ChatMemoryOptions{SessionID: "go-session-1"})
	if err != nil {
		t.Fatalf("NewChatMemory failed: %v", err)
	}

	ts1 := int64(1000)
	ts2 := int64(2000)
	if _, err := chat.AddUserMessage("Migrating from Postgre-SQL to LatticeDB.", latticedb.AddMessageOptions{
		Entities:    []string{"Postgre-SQL", "LatticeDB"},
		TimestampMS: &ts1,
	}); err != nil {
		t.Fatalf("AddUserMessage failed: %v", err)
	}
	if _, err := chat.AddAssistantMessage("PostgreSQL entity merged cleanly.", latticedb.AddMessageOptions{
		Entities:    []string{"PostgreSQL"},
		TimestampMS: &ts2,
	}); err != nil {
		t.Fatalf("AddAssistantMessage failed: %v", err)
	}

	allMsgs, err := chat.Messages(0)
	if err != nil {
		t.Fatalf("Messages failed: %v", err)
	}
	if len(allMsgs) != 2 {
		t.Fatalf("expected 2 messages, got %d", len(allMsgs))
	}

	pastMsgs, err := chat.MessagesAsOf(1500, 0)
	if err != nil {
		t.Fatalf("MessagesAsOf failed: %v", err)
	}
	if len(pastMsgs) != 1 || pastMsgs[0].Role != "user" {
		t.Fatalf("expected 1 user message at AS OF 1500, got %+v", pastMsgs)
	}

	ctx, err := chat.Recall("Migrating", 10, 1000)
	if err != nil {
		t.Fatalf("Recall failed: %v", err)
	}
	if len(ctx.Nodes) == 0 {
		t.Fatalf("expected Recall to return at least 1 context node")
	}

	cleared, err := chat.Clear()
	if err != nil || cleared != 2 {
		t.Fatalf("expected Clear() == 2, got %d (err=%v)", cleared, err)
	}

	// Incremental directory / codebase / Markdown vault indexer
	repoDir := filepath.Join(tmpDir, "repo")
	if err := os.MkdirAll(filepath.Join(repoDir, "docs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repoDir, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "docs", "overview.md"),
		[]byte("# Overview\nReferences `Engine` and [[arch]].\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "docs", "arch.md"),
		[]byte("# Arch\nPersonalized PageRank over local code.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "pkg", "engine.go"),
		[]byte("package pkg\n\ntype Engine struct{}\n\nfunc (e *Engine) Run() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	st1, err := db.IndexDirectory(repoDir, latticedb.IndexOptions{
		HashEmbedDims: 64,
		UseHashEmbed:  true,
	})
	if err != nil {
		t.Fatalf("IndexDirectory pass 1 failed: %v", err)
	}
	if st1.FilesAdded != 3 || st1.FilesUnchanged != 0 || st1.SymbolsCreated < 1 {
		t.Fatalf("unexpected pass 1 stats: %+v", st1)
	}

	st2, err := db.IndexDirectory(repoDir, latticedb.IndexOptions{
		HashEmbedDims: 64,
		UseHashEmbed:  true,
	})
	if err != nil {
		t.Fatalf("IndexDirectory pass 2 failed: %v", err)
	}
	if st2.FilesUnchanged != 3 || st2.FilesAdded != 0 {
		t.Fatalf("unexpected pass 2 stats: %+v", st2)
	}

	if rc := latticedb.RunCLI("--version"); rc != 0 {
		t.Fatalf("expected RunCLI(--version) == 0, got %d", rc)
	}
}
