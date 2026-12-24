# LatticeDB Next Release Notes

Use this file as the draft for the next release after `0.19.1`.

## Summary

This release upgrades LatticeDB's query planner, vector engine, concurrency model,
and language bindings while keeping Format-5 `.ltdb` files compatible without a
format bump:

- **Two-tier hot `VSQ8` + exact `f32` vector search** cuts the HNSW traversal
  working set by ~4x using SIMD integer distance kernels and exact analytical
  branch-and-bound rescoring with zero recall loss.
- **Cost-based hybrid Cypher planning**, `EXPLAIN` and `PROFILE` execution
  modes, built-in `rrf()` Reciprocal Rank Fusion, and `O(V + E)` BFS `DISTINCT`
  variable-length reachability.
- **True parallel multi-core readers** inside a process via `RwLock`, concurrent
  buffer-pool clock eviction, and a ref-counted thread-safe `QueryCache`.
- **Packed `LPR1` batch query FFI** across C, Python, TypeScript, Go, and Java
  (eliminating `O(rows * cols)` FFI calls), with non-blocking worker-thread
  query execution in TypeScript.
- **Reactive `ChangefeedWorker`** in Python, TypeScript, Go, and Java for
  durable, batch-atomic graph enrichment without feedback loops.
- **Two-tier `VSQ8` and HNSW verification in `lattice check`**, automatic `VSQ8`
  hot-tier backfill in `lattice compact`, optional `numpy` in Python, and
  hardened WAL, stream, and Unicode FTS paths.

## Highlights

- **Two-tier `VSQ8` + `f32` vector engine.** Each inline-eligible vector is
  stored both in the exact `f32` B+Tree (inline or `VOF1` overflow chain) and in
  a compact `VSQ8` hot tier (`vector_sq8`, magic `0x5653_5138`) holding affine
  `u8` codes plus a 16-byte `Sq8Meta` header (`offset`, `scale`, `sum_q`,
  `norm_sq`, `flags`). HNSW search traverses the graph purely on hot `VSQ8`
  pages using 4-way SIMD integer kernels, computes rigorous per-candidate lower
  distance bounds for cosine, L2, and inner-product metrics, and fetches cold
  exact `f32` pages (via cold-read buffer-pool protection so hot index pages are
  not evicted) only for candidates whose lower bound can still beat the top-`k`
  cutoff. `CALL db.indexes()` reports vector index encodings (`hnsw_sq8_f32` or
  `hnsw_f32`).
- **Cost-based hybrid Cypher planner, `EXPLAIN`/`PROFILE`, `rrf()`, and BFS
  `DISTINCT`.** Conjunctive `WHERE` predicates (`AND`) are decomposed across
  vector (`<=>`), full-text (`@@`), and property indexes. The planner estimates
  anchor cardinalities, pushes label filters and limits into HNSW search, and
  expands patterns bidirectionally from the most selective endpoint. `EXPLAIN`
  returns the indented physical plan (`operator`, `details`) without running
  mutations; `PROFILE` executes the query and returns `operator`, `details`,
  `rows`, and `elapsed_us` (including `[sq8_eval=..., f32_rescored=...]` on
  `VectorSearch`). `rrf(rank1[, rank2, ...])` computes Reciprocal Rank Fusion
  (`k = 60`, `null` ranks contribute `0.0`), and `MATCH DISTINCT` over
  variable-length paths without path projections uses `O(V + E)` visited-set BFS
  reachability instead of path enumeration.
- **Parallel multi-core readers (`RwLock`).** Read-only queries, vector
  searches, FTS searches, and stream reads acquire a shared `RwLock` on the
  database handle and execute concurrently across CPU cores while mutating
  transactions acquire exclusive write access.
- **Packed `LPR1` batch query FFI & async TypeScript queries.** `include/lattice.h`
  adds `lattice_query_execute_packed` and `lattice_database_query_packed`,
  serializing an entire query result into one little-endian `LPR1` byte buffer.
  Python, TypeScript, Go, and Java decode query results directly from the packed
  buffer, and TypeScript executes `db.query()` and `txn.query()` asynchronously
  on Koffi worker threads without blocking the Node.js event loop.
- **Reactive `ChangefeedWorker` across all four bindings.** Python, TypeScript,
  Go, and Java export `ChangefeedWorker`, which polls `__lattice_changes` from a
  durable consumer offset, filters events by `kinds`, `labels`, `edge_types` /
  `edgeTypes`, `properties`, and `ignore_properties` / `ignoreProperties`
  (preventing enrichment feedback loops), runs the handler inside an active
  write transaction, and commits handler enrichments and the new consumer offset
  atomically.
- **Verification & hardening.** `lattice check` validates `f32`/`VOF1` overflow
  chains, `VSQ8` pages and `Sq8Meta` invariants, cross-chain page cycles,
  `f32 <-> VSQ8` live-ID parity, and HNSW node count parity. WAL frame/payload
  deserialization, upfront stream capacity checks, Unicode codepoint Levenshtein
  distance in fuzzy FTS, Go panic rollback, and Java JNI local-reference lifetimes
  have all been hardened.

## API Notes

- **C API (`include/lattice.h`, additive only):**
  - Types & constants: `lattice_packed_result`, `lattice_query_param`,
    `LATTICE_PACKED_RESULT_MAGIC` (`0x4C505231u`),
    `LATTICE_PACKED_RESULT_VERSION` (`1u`).
  - Functions: `lattice_query_execute_packed`, `lattice_database_query_packed`,
    `lattice_packed_result_data`, `lattice_packed_result_error_stage`,
    `lattice_packed_result_error_message`, `lattice_packed_result_error_code`,
    `lattice_packed_result_error_has_location`, `lattice_packed_result_free`.
  - Existing `lattice_query_prepare` / `lattice_query_execute` /
    `lattice_result_*` functions remain unchanged and fully supported.
- **Python (`latticedb`):**
  - Exports `ChangefeedWorker` from `latticedb`.
  - `numpy` is now optional at import time and only loaded when reading,
    writing, or searching vectors.
- **TypeScript (`@hajewski/latticedb`):**
  - Exports `ChangefeedWorker`, `ChangefeedWorkerOptions`, `ChangefeedHandler`,
    and `OnTrimmedPolicy`.
  - `db.query()` and `txn.query()` execute off the Node.js event loop via
    packed worker-thread FFI calls.
- **Go (`github.com/jeffhajewski/latticedb/bindings/go`):**
  - Adds `ChangefeedWorker`, `ChangefeedWorkerOptions`, `ChangefeedHandler`,
    `OnTrimmedPolicy` (`OnTrimmedError`, `OnTrimmedReset`), and
    `NewChangefeedWorker`.
- **Java (`io.latticedb`):**
  - Adds `ChangefeedWorker` (with `ChangefeedWorker.Builder` and
    `ChangefeedWorker.OnTrimmedPolicy`).

## Upgrade Notes

- **No file format break.** Existing Format-5 `.ltdb` databases open and run as
  before. Vector databases created by earlier Format-5 builds continue to work
  immediately and gain the `VSQ8` hot tier automatically when `lattice compact`
  runs on them.
- **Cypher `CALL db.indexes()`** now includes a `vector` row when a vector index
  is present (`encoding` is `hnsw_sq8_f32` or `hnsw_f32`), alongside `property`
  and `fulltext` rows.

## Validation Notes

- Verified across Zig unit and library tests (`1,123` passed), integration tests
  (`607` passed), simulated power-cut crash tests (`86` passed), Python (`ruff`,
  `mypy`, `206` pytest tests), TypeScript (`tsc`, `eslint`, `175` Jest tests),
  Go binding and conformance suites, and Java JNI symbol link verification.
