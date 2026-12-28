# LatticeDB Go SDK Reference (`github.com/jeffhajewski/latticedb/bindings/go`)

- **Install:** `go get github.com/jeffhajewski/latticedb/bindings/go@v0.23.0` (uses `cgo` + `pkg-config` against installed `liblattice`, or `-tags repolocal` in a repo checkout).
- **Imports:**
  ```go
  import (
      latticedb "github.com/jeffhajewski/latticedb/bindings/go"
      latticeembedding "github.com/jeffhajewski/latticedb/bindings/go/embedding"
  )
  ```
- **Gotchas:**
  1. Pass integer properties as `int64(...)` (not untyped `int` when explicit typing matters, since LatticeDB stores signed 64-bit integers).
  2. `OpenOptions.DisableWAL` and `OpenOptions.DisableLock` are opt-out booleans (WAL and file locking are enabled by default).

## Core API Contract

| Task | Exact Go Call | Notes |
|---|---|---|
| Open & close | `db, err := latticedb.Open("app.ltdb", latticedb.OpenOptions{Create: true})`<br>`defer db.Close()` | Pass `":memory:"` for ephemeral in-memory DB |
| Declare indexes | `db.CreateNodePropertyIndex("Entity", "name")`<br>`db.CreateNodeFTSIndex("Note", "body")`<br>`db.CreateNodeVectorIndex("Note", "embedding", 384, latticedb.VectorIndexOptions{})` | Declare via `db`, never Cypher DDL |
| Transactions | `err := db.Update(func(tx *latticedb.Tx) error { ... })` / `db.View(func(tx *latticedb.Tx) error { ... })` | Commits on `nil` error, rolls back on non-nil error |
| Bulk insert | `ids, err := tx.BatchInsertNodes([]latticedb.CreateNodeOptions{{Labels: []string{"Note"}, Properties: map[string]latticedb.Value{"body": "..."}}})`<br>`eids, err := tx.BatchInsertEdges([]latticedb.BatchEdgeSpec{{SourceID: ids[0], TargetID: ids[1], Type: "RELATES_TO"}})` | Single cgo round-trip |
| Entity resolution | `res, err := tx.ResolveEntity(latticedb.ResolveEntityOptions{Label: "Entity", Name: "Postgre-SQL"})` | Returns `ResolveEntityResult` (`NodeID`, `Created`, `MatchKind`) |
| Cypher query | `res, err := db.Query("MATCH (n:Note) WHERE n.k = $k RETURN n.body AS b", map[string]latticedb.Value{"k": "v"})` | `res.Rows` is `[]map[string]latticedb.Value` (`nil` when no params) |
| Local GGUF embed | `vec, err := latticeembedding.Native("text", "bge-small")`<br>`scores, err := latticeembedding.NativeRerank("query", docs, "ms-marco-minilm")` | Also `db.AutoEmbed(latticedb.AutoEmbedderOptions{...})` |
| GraphRAG context | `ctx, err := db.RetrieveContext(latticedb.ContextOptions{Query: "...", UseLocalEmbed: true, EmbedModel: "bge-small", MaxHops: 2, MaxTokens: 1500})` | `ctx.Text`, `ctx.Nodes`, `ctx.Edges` |
| Index & Chat | `stats, err := db.IndexDirectory("./docs", latticedb.IndexOptions{EmbedModel: "bge-small", UseLocalEmbed: true})`<br>`chat, err := latticedb.NewChatMemory(db, latticedb.ChatMemoryOptions{SessionID: "s1"})` | `chat.AddUserMessage`, `chat.Messages(limit)`, `chat.MessagesAsOf(asOfMS, limit)`, `chat.Recall` |
| CoW fork & CLI | `fork, err := db.Fork()` -> `stats, err := db.MergeFork(fork)` / `latticedb.RunCLI("--version")` | Instant Copy-on-Write sandbox |
