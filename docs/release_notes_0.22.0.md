# LatticeDB 0.22.0 Release Notes

## Summary

- **Zero-Dependency Native GGUF BERT Embedding Engine**: Memory-mapped GGUF v2/v3 inference engine (`F32`, `F16`, `Q8_0`, `Q4_0`, `Q4_1`, WordPiece and SentencePiece tokenizers, `CLS` and `MEAN` pooling) compiled directly into `liblattice`, accelerated via Apple `Accelerate` AMX (`~2.5–4.6 ms` single query) and Apple `Metal` GPU compute shaders (`426–1,201 embeds/s` batched) on macOS and `@Vector(8, f32)` SIMD on Linux and Windows.
- **Auto-Downloaded Model Presets, Self-Hosted Mirrors & Inline Cypher `embed()`**: Built-in SHA-256 verified presets (`bge-small` [default, 384-d], `minilm` [384-d], `bge-small-f16` [384-d]), custom mirror support (`LATTICE_MODEL_BASE_URL`), `hf://...` URIs, `lattice models` & `lattice embed` CLI commands, `lattice mcp --embed-model`, inline Cypher `embed(text[, model])` with HNSW pushdown and per-row distance caching, and `LocalEmbedder()` defaulting to `'native'` across SDKs.
- **2.09M nodes/s Batched Node & Edge Ingestion**: Pinned B+Tree `BatchInsertCursor` leaf runs, zero-copy right-edge leaf splits, `TxnOverlay` arena staging, chunk-packed WAL batch records, and single-call `batch_insert_nodes` / `batch_insert_edges` across C and all language bindings (`2.09M nodes/s` with `changefeed=off`, `953K nodes/s` with 4 durable CDC events/node, `543K edges/s`).
- **Co-Hosted MCP + Live Studio & Package-Bundled CLIs**: `lattice mcp <db> --studio` co-hosts Lattice Studio live inside the MCP process over a shared database handle and `RwLock`, and `pip install latticedb` (`uvx latticedb`) / `npm install @hajewski/latticedb` (`npx @hajewski/latticedb`) expose the full native CLI with no separate binary download.
- **Native 4-Tier Entity Resolution, Ebbinghaus Recency Decay, `AgentMemoryToolkit` & 3-Way `SnapshotSession` Sync**: Engine-level `resolve_entity` / `resolveEntity` / `ResolveEntity` / `lattice_resolve_entity` deduplication, Ebbinghaus time-decay (`recency_half_life_ms`) and importance weighting in `retrieveContext`, LLM tool-schema `AgentMemoryToolkit` with CoW sandboxes, and 3-way object-store snapshot rebasing.
- **Head-to-Head Hybrid Retrieval Benchmarks & Comparison Guides**: Reproducible `zig build capi-benchmark -- --suite hybrid` suite against SQLite 3.51 under matching WAL + `fsync` durability (`1.15x` faster batch writes, `3.45x` faster `*1..5` `DISTINCT` BFS reachability, `144x` faster vector+1-hop, `74x` faster hybrid BM25+HNSW+RRF+2-hop) and expanded competitive comparison documentation.

## Highlights

- **Built-in GGUF Embedding Engine (`Accelerate` AMX + `Metal` GPU + SIMD)**:
  - Runs standard `llama.cpp` GGUF v2/v3 BERT and Nomic-BERT encoders directly from memory-mapped `.gguf` files with zero external C/C++, Python, or ONNX runtime dependencies.
  - Dynamically resolves Apple `Accelerate.framework` (`cblas_sgemm`) and `Metal.framework` (runtime-compiled `16x16` tiled MSL `lattice_linear_bias` compute kernel with fused GELU over unified-memory buffers) from Darwin's dyld shared cache at runtime, requiring zero extra `-framework` linker flags for static, shared, Go `cgo`, Python `ctypes`, Node `koffi`, or Swift `XCFramework` builds.
  - Curated presets (`bge-small`, `minilm`, `bge-small-f16`), HuggingFace `hf://<org>/<repo>/<file.gguf>` specs, HTTPS URLs, and air-gapped `.gguf` paths download atomically into `~/.cache/latticedb/models` (`LATTICE_MODEL_CACHE_DIR`) with streaming SHA-256 verification and custom mirror support (`LATTICE_MODEL_BASE_URL`, `HF_ENDPOINT`, `HF_TOKEN`).
  - Cypher `embed(text[, model])` and `hashEmbed(text[, dimensions])` evaluate invariant query embeddings once at plan open, push directly into two-tier `VSQ8` + `f32` HNSW index search (`WHERE n.embedding <=> embed($q) < 0.35`), elide redundant sorting on `ORDER BY`, and reuse cached distances in `RETURN`.
- **High-Throughput Batched Graph Writes**:
  - `BatchInsertCursor` keeps B+Tree leaf pages pinned across sorted key runs and splits sequentially appended leaves at the right edge without rebalancing copies.
  - `TxnOverlay` arena allocation and packed WAL batch frames eliminate per-property heap churn and WAL header overhead, reaching `2,087,000 nodes/s` (`0.42 ms` per 1,000-node `fsync` transaction with `changefeed=off`) and `953,000 nodes/s` with full 4-event-per-node durable CDC enabled.
- **Zero-Install Agent Ergonomics (`uvx` / `npx`, Co-Hosted Studio, Entity Resolution, Toolkits)**:
  - Exported `lattice_cli_main(argc, argv)` from `liblattice` and wired `latticedb` console entrypoints into Python wheels and npm packages so `uvx latticedb mcp memory.ltdb --embed-model=bge-small --studio` and `npx @hajewski/latticedb studio app.ltdb --open` work out of the box.
  - 4-tier entity resolution cascades across case/accent-folded exact matches, `aliases` lists, length-guarded Levenshtein fuzzy search, and scoped HNSW semantic similarity, automatically recording new surface forms as aliases or creating canonical entities.
  - `retrieveContext` / `CALL db.retrieveContext` supports `recency_half_life_ms` (`recencyHalfLifeMs`), `timestamp_property`, `reference_time_ms`, `importance_property`, `importance_weight`, `use_local_embed` (`useLocalEmbed`), and `embed_model` (`embedModel`).
  - Python and TypeScript ship `AgentMemoryToolkit` (OpenAI / Vercel AI SDK / LiteLLM tool definitions + speculative CoW fork execution) and `SnapshotSession` (`sync_snapshot` / `syncSnapshot`) for 3-way CoW rebasing of serialized `.ltdb` snapshots against S3/R2/GCS/filesystem stores.

## API Notes

- **C API (`include/lattice.h`, additive only)**:
  - Native local embeddings: `lattice_local_embed`, `lattice_local_embed_batch`, `lattice_local_embed_info`.
  - Batched graph mutations: `lattice_batch_node_spec`, `lattice_batch_insert_nodes`, `lattice_batch_edge_spec`, `lattice_batch_insert_edges`.
  - Entity resolution & CLI entrypoint: `lattice_resolve_action`, `lattice_resolve_tier`, `lattice_resolve_entity_options`, `lattice_resolve_entity_result`, `lattice_resolve_entity`, `lattice_resolve_entity_txn`, `lattice_cli_main`.
  - Extended `lattice_context_options` with recency decay, importance weighting, and `use_local_embed` / `embed_model`.
- **CLI**:
  - `lattice models [list|pull|path] [model] [--format=table|json|csv]`
  - `lattice embed "<text>" [--model=<spec>] [--format=table|json|csv]`
  - `lattice mcp <path> [--embed-model=<spec>] [--studio] [--studio-port=<port>]`
- **Python (`latticedb`)**:
  - `native_embed`, `native_embed_batch`, `native_embed_info`, `NativeEmbedModelInfo`, and `LocalEmbedder` (now defaulting to `backend="native"`).
  - `txn.batch_insert_nodes`, `txn.batch_insert_edges`, `db.resolve_entity` / `txn.resolve_entity`, `AgentMemoryToolkit`, `SnapshotSession` / `sync_snapshot`, and `latticedb` CLI script.
- **TypeScript (`@hajewski/latticedb`)**:
  - `nativeEmbed`, `nativeEmbedBatch`, `nativeEmbedInfo`, `NativeEmbedModelInfo`, and `LocalEmbedder` (now defaulting to `backend: "native"`).
  - `txn.batchInsertNodes`, `txn.batchInsertEdges`, `db.resolveEntity`, `AgentMemoryToolkit`, `SnapshotSession` / `syncSnapshot`, and `latticedb` bin wrapper.
- **Go (`github.com/jeffhajewski/latticedb/bindings/go`)**:
  - `embedding.Native`, `embedding.NativeBatch`, `embedding.NativeInfo`, `embedding.ModelInfo`, `tx.BatchInsertNodes`, `tx.BatchInsertEdges`, `db.ResolveEntity` / `tx.ResolveEntity`, and updated `ContextOptions`.

## Upgrade Notes

- **No file format change and no migration.** Existing Format-5 `.ltdb` databases open and run as-is.
- **`LocalEmbedder()` default backend in Python and TypeScript:** Calling `LocalEmbedder()` with no arguments now defaults to `backend="native"` (`bge-small`, 384 dimensions, zero extra Python/Node packages) instead of requiring `fastembed` or `@huggingface/transformers`. Pass `backend="fastembed"`, `backend="sentence-transformers"`, or `backend="transformers"` explicitly if an existing pipeline expects ONNX/PyTorch adapters.

## Validation Notes

- Cross-compiled `shared` and `cli` across `x86_64-linux-gnu`, `aarch64-linux-gnu`, `x86_64-macos`, `aarch64-macos`, `x86_64-windows-gnu`, and `aarch64-windows-gnu`.
- Zig unit & library tests (`1,131` passed), integration tests (`622` passed), and crash-recovery suite passed.
- Python (`225` `pytest` tests, strict `mypy`, `ruff`), TypeScript (`tsc`, `eslint`, `17` Jest suites / `194` tests), and Go (`go test -tags repolocal ./...`) passed.
