# LatticeDB Next Release Notes

Use this file as the draft for the next release after `0.20.0`.

## Summary

- Added scoped per-`(Label, property)` two-tier HNSW (`VSQ8` + exact `f32`) vector indexes, allowing multiple embeddings per node and per database with independent dimensions, distance metrics, and HNSW parameters.
- Added non-blocking online hot backup (`lattice_database_backup` and `db.backup(...)`) across the C API and Python, TypeScript, Go, and Java bindings, allowing standalone point-in-time snapshots while concurrent read queries and read-only transactions continue without blocking.
- Added `lattice mcp <path>`, a zero-dependency single-binary Model Context Protocol (MCP) JSON-RPC 2.0 server over stdio supporting Cypher, schema/index inspection, BM25/fuzzy/vector search, and temporal agent memory tools (`lattice_remember`, `lattice_recall`, `lattice_link`, `lattice_forget`).
- Added `lattice studio <path>`, an embedded local visual property-graph, Cypher, vector sparkline, live SSE changefeed, and GraphRAG Personalized PageRank workbench served directly from the `lattice` CLI binary.
- Added Forward-Push Local Personalized PageRank (`personalizedPageRank`) and one-call token-budgeted GraphRAG context retrieval (`retrieveContext`) across Zig core, C API, and Python, TypeScript, Go, and Java bindings.
- Added microsecond zero-page-copy database branching (`db.fork()`) backed by atomic reference-counted 4 KB Copy-on-Write chunks across `:memory:`, deserialized, read-only, and file-backed databases in Zig core, C API, and all four language bindings.
- Added declarative `AutoEmbedder` reactive embedding pipelines built on `ChangefeedWorker` across Python, TypeScript, Go, and Java.

## Highlights

- **Scoped Per-`(Label, property)` Vector Indexes**:
  - Declare any number of node vector indexes on `(label, property)` pairs, each with its own `dimensions`, `metric` (`cosine`, `euclidean`, `dot_product`), `m`, and `ef_construction`, backed by the persistent `VectorCatalog` (`VDEF`) and two-tier `VSQ8` + `f32` `HnswIndex`.
  - Store multiple vectors on a single node via Cypher (`CREATE`, `MERGE`, `SET n.title_vec = $v`, `REMOVE n.title_vec`) or transactional `set_vector(node_id, key, vec)` / `get_vector` / `remove_vector`.
  - Query scoped vector indexes directly through `WHERE n.prop <=> $q < threshold`, `ORDER BY n.prop <=> $q LIMIT k`, `CALL db.indexes()`, and direct binding APIs, while preserving full backward compatibility and coexistence with the database-wide `embedding` index.
  - Full WAL crash-recovery rebuild and `lattice check` two-tier verification across all declared scoped vector indexes.
- **Non-Blocking Online Hot Backup**:
  - Exposed `lattice_database_backup` (`lattice_backup_stats`) in the C API and `db.backup(...)` across Python, TypeScript (asynchronous Koffi worker execution), Go, and Java.
  - Uses brief exclusive quiescing followed by a lock downgrade to shared-read mode (`DbRwLock`) while streaming pages to `<dest>.partial`, `fsync`ing, atomically renaming into place, and syncing the parent directory—allowing multi-threaded readers and open read-only transactions to run concurrently without blocking while writers wait cleanly.
- **Zero-Dependency `lattice mcp` Server**:
  - Built into the `lattice` CLI (`lattice mcp <path> [--read-only]`), speaking MCP JSON-RPC 2.0 (`2024-11-05` / `2025-03-26` / `2025-06-18`) over both newline-delimited JSON and `Content-Length` framing, with auto-create on writable open.
  - Exposes `lattice_schema`, `lattice_query`, `lattice_search`, and temporal agent memory tools (`lattice_remember` with automatic `(label, key)` temporal supersession via `valid_from` / `valid_to` and `[:SUPERSEDES]` edges, `lattice_recall`, `lattice_link`, and `lattice_forget`), plus `lattice://schema` resources and Cypher/memory workflow prompts.
- **Embedded `lattice studio` Visual Inspector**:
  - Built into the `lattice` CLI (`lattice studio <path> [--port=7474] [--host=127.0.0.1] [--open] [--read-only] [--create]`), serving an embedded editorial UI and thread-safe HTTP/1.1 + SSE API (`compat.RwLock`).
  - Includes a 60fps HTML5 Canvas2D property-graph renderer (force-directed and concentric radial layouts, double-click 1-hop expansion, Shift+Click BFS shortest path, k-NN vector similarity halos, and PPR spreading-activation heat overlays), a Cypher workbench with visual `EXPLAIN`/`PROFILE` operator pipelines, an Entity & Vector Waveform Sparkline Inspector with inline CRUD, an interactive GraphRAG Context Lab, a Schema & Index explorer with live search bench, and a real-time SSE `__lattice_changes` stream tape with storage maintenance controls.
- **Native GraphRAG Context Retrieval & Forward-Push Local PPR**:
  - Implemented sub-millisecond Andersen-Chung-Lang Forward-Push Personalized PageRank touching only the local neighborhood around seed nodes, with optional degree-based hub dampening (`1 / ln(e + deg)`) and temporal `valid_from` / `valid_to` filtering (`active_only` and point-in-time `as_of_ms`).
  - Implemented one-call `retrieveContext` combining explicit seeds, BM25 + fuzzy FTS search, global or scoped HNSW vector similarity (or built-in `hashEmbed`), Reciprocal Rank Fusion (RRF), Local PPR expansion, induced connecting relationship extraction, and token-budgeted prompt rendering.
- **Instant Copy-on-Write `db.fork()`**:
  - Creates isolated writable in-memory forks in microseconds without copying database pages upfront, preserving pre-mutation 4 KB blocks on demand when the parent database mutates, checkpoints, truncates, or closes—ideal for speculative agent rollouts, dry-run migrations, and parallel test isolation.
- **Declarative `AutoEmbedder` Pipelines**:
  - Keeps scoped `(Label, property)` HNSW vector indexes synchronized with text properties automatically via `ChangefeedWorker` (`ignore_properties=[vector_property]` for loop prevention), supporting built-in `hash_embed`, HTTP `EmbeddingClient`, or custom embedding callbacks in backfill, one-step/drain, or continuous background modes.

## API Notes

- **C API (`include/lattice.h`)**:
  - `lattice_node_vector_index_create`, `lattice_node_vector_index_drop`, `lattice_node_vector_index_exists`
  - `lattice_vector_search_index`, `lattice_vector_search_index_txn`
  - `lattice_node_set_vector`, `lattice_node_get_vector`, `lattice_node_remove_vector` now accept any property key matching a declared scoped vector index on one of the node's labels (in addition to `"embedding"` / `""` / `NULL` for the global index).
  - `lattice_backup_stats` and `lattice_database_backup(db, dest_path, stats_out)`
  - `lattice_database_fork(db, &forked_db)`
  - `lattice_ppr` / `lattice_ppr_txn` (`lattice_ppr_result_*`) and `lattice_retrieve_context` / `lattice_retrieve_context_txn` (`lattice_context_options`, `lattice_context_result_*`)
- **Python**:
  - `db.create_node_vector_index(label, prop, dimensions, *, metric="cosine", m=16, ef_construction=200)`, `db.drop_node_vector_index(label, prop)`, `db.has_node_vector_index(label, prop)`
  - `db.vector_search(vector, *, k=10, ef_search=64, label=None, prop=None)` and `txn.vector_search(...)`
  - `db.backup(dest_path) -> BackupStats`
  - `db.fork() -> Database`
  - `db.personalized_pagerank(seeds, ...)` / `txn.personalized_pagerank(...)` and `db.retrieve_context(...)` / `txn.retrieve_context(...)` (`PprNode`, `ContextResult`)
  - `db.auto_embed(label, text_property, *, vector_property=..., dimensions=..., embedder=...) -> AutoEmbedder`
- **TypeScript**:
  - `await db.createNodeVectorIndex(label, property, dimensions, options?)`, `await db.dropNodeVectorIndex(label, property)`, `await db.hasNodeVectorIndex(label, property)`
  - `await db.vectorSearch(vector, { k?, efSearch?, label?, property? })` and `await txn.vectorSearch(...)`
  - `await db.backup(destPath) -> Promise<BackupStats>`
  - `await db.fork() -> Promise<Database>`
  - `await db.personalizedPageRank(seeds, options?)` / `await txn.personalizedPageRank(...)` and `await db.retrieveContext(options?)` / `await txn.retrieveContext(...)`
  - `db.autoEmbed(label, textProperty, options?) -> AutoEmbedder`
- **Go**:
  - `db.CreateNodeVectorIndex(label, property, dimensions, VectorIndexOptions{...})`, `db.DropNodeVectorIndex(label, property)`, `db.HasNodeVectorIndex(label, property)`
  - `db.VectorSearchIndex(label, property, vector, opts)` / `VectorSearchOptions{Label, Property}` and `tx.VectorSearchIndex(...)`
  - `db.Backup(destPath) -> (BackupStats, error)`
  - `db.Fork() -> (*DB, error)`
  - `db.PersonalizedPageRank(seeds, PprOptions)` / `tx.PersonalizedPageRank(...)` and `db.RetrieveContext(ContextOptions)` / `tx.RetrieveContext(...)`
  - `db.AutoEmbed(AutoEmbedOptions) -> (*AutoEmbedder, error)`
- **Java**:
  - `db.createNodeVectorIndex(label, property, dimensions, VectorIndexOptions)`, `db.dropNodeVectorIndex(label, property)`, `db.hasNodeVectorIndex(label, property)`
  - `db.vectorSearch(label, property, vector, opts)` and `tx.queryVector(label, property, vector, opts)`
  - `db.backup(String | Path) -> BackupStats`
  - `db.fork() -> Database`
  - `db.personalizedPageRank(seeds, PprOptions)` / `tx.personalizedPageRank(...)` and `db.retrieveContext(ContextOptions)` / `tx.retrieveContext(...)`
  - `db.autoEmbed(label, textProperty, vectorProperty, dimensions, embedder) -> AutoEmbedder.Builder`

## Upgrade Notes

- Databases that declare scoped per-`(Label, property)` vector indexes raise the format-5 minimum reader flag `scoped_vector_indexes` so older releases refuse to open them with an explicit version error rather than misinterpreting `VDEF` catalog records. Databases that do not declare scoped vector indexes remain readable by existing format-5 readers.

## Validation Notes

- `zig build && zig build test && zig build integration-test && zig build crash-test`
- Python: `pytest`, `ruff check`, `mypy`
- TypeScript: `npm run build`, `npm run lint`, `npm test`
- Go: `go test -tags repolocal ./...`
- Java: JNI bridge compiled and linked cleanly with `-Wall -Wextra -Werror`
