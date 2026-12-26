# LatticeDB 0.21.0 Release Notes

## Summary

- **Embedded `lattice studio` Visual Workbench & Prometheus Observability**: Single-binary local HTTP + SSE visual property-graph inspector (`lattice studio <path>`), GraphRAG Context Lab, visual `EXPLAIN`/`PROFILE` operator pipelines, live 1.5s Canvas2D telemetry sparklines, Slow-Query Flight Recorder with 1-click **Profile in Workbench**, and a scrape-ready `GET /metrics` Prometheus / OpenMetrics (`0.0.4`) endpoint.
- **Zero-Dependency `lattice mcp` Server**: Built-in Model Context Protocol JSON-RPC 2.0 server (`lattice mcp <path>`) over stdio with Cypher query execution, hybrid search, schema inspection, and temporal agent memory tools (`lattice_remember`, `lattice_recall`, `lattice_link`, `lattice_forget`).
- **Hybrid GraphRAG Context Retrieval & Forward-Push Local PPR**: Sub-millisecond Andersen-Chung-Lang Personalized PageRank (`personalizedPageRank`) and one-call token-budgeted subgraph context retrieval (`retrieveContext`) across Zig core, C API, Cypher `CALL` procedures, and Python, TypeScript, Go, Java, and Swift bindings.
- **Instant Copy-on-Write Branching, Diff, and Atomic Merge**: Microsecond zero-page-copy database forks (`db.fork()`), horizon-aware structural delta inspection (`diff()`), and single-transaction ACID fork merging (`mergeFork()`) across `:memory:`, deserialized, read-only, and file-backed databases.
- **Scoped Per-`(Label, property)` Vector Indexes & Declarative `AutoEmbedder`**: Multiple two-tier `VSQ8` + exact `f32` HNSW vector indexes per node and per database with independent dimensions and distance metrics, paired with reactive `AutoEmbedder` pipelines over `__lattice_changes`.
- **Engine Observability & First-Class Cypher `CALL` Procedures**: Lock-free 20-bucket microsecond latency histograms, 32-entry circular slow-query flight recorder, stream consumer-lag tracking, `lattice metrics` CLI, and `CALL db.metrics()`, `CALL algo.ppr(...)`, `CALL algo.shortestPath(...)`, and `CALL db.retrieveContext(...)`.
- **Non-Blocking Online Hot Backup & Universal Apple `XCFramework`**: Concurrent reader-friendly `db.backup(...)` across all bindings plus `scripts/build_xcframework.sh` packaging universal `LatticeDBCore.xcframework` slices for the Swift 6 client (`latticedb-swift`).

## Highlights

- **Embedded `lattice studio` Visual Workbench & Live Telemetry**:
  - Built directly into the `lattice` CLI (`lattice studio <path> [--port=7474] [--host=127.0.0.1] [--open] [--read-only] [--create]`), serving an embedded UI aligned with `latticedb.org` (Crisp Light & Midnight Cobalt Dark themes) over a thread-safe `RwLock` HTTP/1.1 + SSE server.
  - Features a 60fps HTML5 Canvas2D graph engine (layered topological hierarchy, spring-electric force, and concentric radial layouts; constant arc-length edge signal pulses; double-click 1-hop expansion; Shift+Click BFS shortest path; k-NN similarity halos; and PPR activation heat overlays), a docked Cypher workbench, an Entity & Vector Waveform Sparkline Inspector, an interactive GraphRAG Context Lab, a Schema & Index Search Bench, and an Observability console exposing `GET /metrics` for Prometheus/OpenTelemetry scraping.
- **Native Engine Observability & Slow-Query Flight Recorder**:
  - Lock-free atomic gauges/counters and 20-bucket microsecond latency histograms (`p50`, `p95`, `p99`, `avg`, `max`) instrument storage VFS I/O, buffer pool hit ratio and evictions, WAL frames/syncs, transactions, query cache, Cypher execution, HNSW vector search, BM25/fuzzy FTS, Local PPR, and GraphRAG `retrieveContext`.
  - Tracks durable stream and `AutoEmbedder` consumer offsets against stream heads to surface consumer lag in real time.
  - Zero-heap-allocation 32-entry circular `SlowQueryRecorder` (configurable microsecond threshold; `0 µs` captures every executed query) records duration, row count, AST cache hit, write/error status, and Cypher text.
  - Accessible via `lattice metrics <path> [--format=table|json|csv|prometheus]`, Studio `GET /metrics` and `GET/POST /api/metrics`, `CALL db.metrics()`, and all language bindings.
- **First-Class Cypher `CALL` Procedures**:
  - `CALL db.metrics() YIELD name, category, value`
  - `CALL algo.ppr(seeds[, options]) YIELD node, nodeId, score, hop, isSeed`
  - `CALL algo.shortestPath(source, target[, options]) YIELD step, node, nodeId, edge, edgeId, relationshipType`
  - `CALL db.retrieveContext(queryText[, options]) YIELD rank, node, nodeId, score, hop, isSeed, renderedText, estimatedTokens`
  - Yielded `node` and `edge` bindings are first-class graph entities usable directly in downstream `MATCH`, `WHERE`, and `RETURN` projections.
- **Copy-on-Write `fork()`, Structural `diff()`, and Atomic `mergeFork()`**:
  - `db.fork()` snapshots `:memory:`, deserialized, read-only, and file-backed databases in microseconds via atomic ref-counted 4 KB Copy-on-Write page chunks.
  - Fork handles record pre-fork node and edge allocation horizons so `diffFrom` / `diff` and `mergeFork` accurately separate post-fork creations from pre-fork entity mutations—even when both parent and fork allocate overlapping sequential IDs concurrently.
  - `mergeFork` remaps newly created fork node IDs onto fresh parent IDs and applies all node/edge additions, property/label modifications, and deletions inside a single ACID write transaction.
- **Scoped Per-`(Label, property)` Vector Indexes & `AutoEmbedder`**:
  - Declare any number of `(Label, property)` two-tier `VSQ8` + `f32` HNSW vector indexes with independent `dimensions`, `metric`, `m`, and `ef_construction`, queried via Cypher `<=>`, `CALL db.indexes()`, or binding search APIs, and verified by `lattice check`.
  - Declarative `AutoEmbedder` pipelines watch `__lattice_changes` from a durable consumer offset, backfill labeled nodes, and synchronize text properties into scoped vector indexes while ignoring vector writes to prevent feedback loops.
- **Zero-Dependency `lattice mcp` Server & Non-Blocking Online Hot Backup**:
  - `lattice mcp <path> [--read-only]` speaks MCP JSON-RPC 2.0 over newline-delimited JSON and `Content-Length` stdio framing with `lattice_schema`, `lattice_query`, `lattice_search`, `lattice_remember` (with automatic `valid_from`/`valid_to` and `[:SUPERSEDES]` temporal lineage), `lattice_recall`, `lattice_link`, and `lattice_forget`.
  - `db.backup(dest_path)` briefly quiesces dirty pages, downgrades to a shared read lock, streams a standalone database snapshot to `<dest>.partial`, `fsync`s, and atomically renames into place without blocking concurrent readers.

## API Notes

- **C API (`include/lattice.h`, additive only)**:
  - Scoped vector indexes: `lattice_node_vector_index_create`, `lattice_node_vector_index_drop`, `lattice_node_vector_index_exists`, `lattice_vector_search_index`, `lattice_vector_search_index_txn`.
  - Online backup & CoW branching: `lattice_backup_stats`, `lattice_database_backup`, `lattice_database_fork`, `lattice_merge_stats`, `lattice_database_diff_json`, `lattice_database_merge_fork`.
  - GraphRAG & Local PPR: `lattice_graph_ppr`, `lattice_graph_ppr_txn`, `lattice_ppr_result_*`, `lattice_context_options`, `lattice_retrieve_context`, `lattice_retrieve_context_txn`, `lattice_context_result_*`.
  - Observability: `lattice_database_metrics_json`, `lattice_database_metrics_prometheus`, `lattice_database_metrics_reset`, `lattice_database_set_slow_query_threshold_us`, `lattice_database_clear_slow_queries`.
- **Python (`latticedb`)**:
  - `create_node_vector_index`, `drop_node_vector_index`, `has_node_vector_index`, scoped `vector_search(..., label=..., prop=...)`
  - `backup` (`BackupStats`), `fork`, `diff`, `merge_fork` (`MergeStats`)
  - `personalized_pagerank` (`PprNode`), `retrieve_context` (`ContextResult`), `auto_embed` (`AutoEmbedder`)
  - `metrics`, `metrics_prometheus`, `reset_metrics`, `set_slow_query_threshold_us`, `clear_slow_queries`
- **TypeScript (`@hajewski/latticedb`)**:
  - `createNodeVectorIndex`, `dropNodeVectorIndex`, `hasNodeVectorIndex`, scoped `vectorSearch`
  - `backup` (`BackupStats`), `fork`, `diff` (`GraphDiff`), `mergeFork` (`MergeStats`)
  - `personalizedPageRank` (`PprNode`), `retrieveContext` (`ContextResult`), `autoEmbed` (`AutoEmbedder`)
  - `metrics` (`DatabaseMetrics`), `metricsPrometheus`, `resetMetrics`, `setSlowQueryThresholdUs`, `clearSlowQueries`
- **Go (`github.com/jeffhajewski/latticedb/bindings/go`)**:
  - `CreateNodeVectorIndex`, `DropNodeVectorIndex`, `HasNodeVectorIndex`, `VectorSearchIndex`
  - `Backup` (`BackupStats`), `Fork`, `Diff` / `DiffJSON` (`GraphDiff`), `MergeFork` (`MergeStats`)
  - `PersonalizedPageRank` (`PPRNode`), `RetrieveContext` (`ContextResult`), `AutoEmbed` (`AutoEmbedder`)
  - `Metrics` / `MetricsJSON`, `MetricsPrometheus`, `ResetMetrics`, `SetSlowQueryThresholdMicros`, `ClearSlowQueries`
- **Java (`io.latticedb`)**:
  - `createNodeVectorIndex`, `dropNodeVectorIndex`, `hasNodeVectorIndex`, scoped `vectorSearch`
  - `backup` (`BackupStats`), `fork`, `diffJson`, `mergeFork` (`MergeStats`)
  - `personalizedPageRank` (`PprNode`), `retrieveContext` (`ContextResult`), `autoEmbed` (`AutoEmbedder`)
  - `metricsJson`, `metricsPrometheus`, `resetMetrics`, `setSlowQueryThresholdMicros`, `clearSlowQueries`
- **Apple / Swift (`scripts/build_xcframework.sh` & `latticedb-swift`)**:
  - Cross-compiles universal `LatticeDBCore.xcframework` static libraries for Swift Package Manager consumption with zero `unsafeFlags`.

## Upgrade Notes

- **No file format break.** Existing Format-5 `.ltdb` files open and run without migration. Databases that declare scoped per-`(Label, property)` vector indexes set the Format-5 minimum-reader feature flag `scoped_vector_indexes` so older releases refuse them cleanly rather than misreading `VDEF` catalog entries; databases without scoped vector indexes keep their existing reader compatibility.

## Validation Notes

- Zig core, CLI, and unit tests (`1,140` passed) and integration tests (`620` passed, including loopback TCP `studio_test`, `metrics_test`, `procedure_algo_test`, and `fork_test`).
- Python (`ruff check`, `mypy`, `216` pytest tests), TypeScript (`tsc`, `eslint`, `185` Jest tests), Go (`go test -tags repolocal ./...`), Java JNI (`-Wall -Wextra -Werror` compile & link verification), and Swift 6 (`swift test` against `LatticeDBCore.xcframework`).
