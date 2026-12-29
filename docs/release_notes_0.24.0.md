# LatticeDB 0.24.0 Release Notes

## Summary

- **Temporal Relationship Supersession, Provenance Closure, Keyed Upsert & Pre-Filtered Search**: Language-agnostic storage and index primitives for agent memory and multi-tenant GraphRAG (`upsert_node_by_key`, SQL:2011 half-open `[valid_from, valid_to)` `assert_temporal_edge`, transitive BFS `forget_closure` in `.tombstone` and `.hard_delete` modes with zero FTS/HNSW leakage, zero-copy `has_vector`, pre-filtered HNSW & BM25 predicate pushdown, and numeric `[window_start_ms, window_end_ms]` retrieval windows).
- **Zero-Dependency AEAD Storage Encryption (`EncryptedVfs`)**: Built-in `XChaCha20-Poly1305` encrypted-at-rest `.ltdb` and `-wal` vaults (`"LENC"` header, per-block 192-bit CSPRNG nonces, 32-byte AAD anti-splice/reorder binding, crash-atomic block bijection) via `lattice_open_encrypted`, `--encryption-key`, `LATTICE_ENCRYPTION_KEY`, and `encryption_key` / `encryptionKey`.
- **Cross-Process Concurrent WAL Snapshot Readers**: Two-slot POSIX `fcntl` byte-range locking (`[0, 1)` writer lock, `[1, 2)` shared reader snapshot / checkpoint barrier) paired with `OverlayVfs` in-memory WAL replay so `lattice query --read-only`, `lattice info`, Studio, MCP, and reader processes query live committed snapshots while an active writer commits.
- **Sub-10ms CSR Graph Analytics & Global GraphRAG Communities**: Zero-setup compressed-sparse-row (`CsrGraph`) analytics built into Cypher: `CALL algo.pageRank()`, `CALL algo.leiden()` (with connectivity refinement), `CALL algo.louvain()`, `CALL algo.wcc()`, and `CALL algo.degree()`.
- **`@hajewski/latticedb-wasm` Browser & Edge SDK**: Dual ESM/CJS TypeScript package wrapping the `wasm32-wasi` + `simd128` engine with `MemoryStorageAdapter`, `IndexedDBStorageAdapter`, and `OpfsStorageAdapter`, plus upgraded browser playground presets.
- **Zero-Dependency Rust SDK (`latticedb`) & Multi-Hop GraphRAG Benchmark**: Safe, `Send + Sync`, zero-dependency Rust crate (`bindings/rust`) for CLI, server, and Tauri v2 desktop apps, paired with a reproducible multi-hop GraphRAG benchmark achieving **91.7% complete chain recall at 0.13 ms p50** (vs 8.3% flat BM25 and 2.1% flat hybrid RRF).
- **Agent-Native Documentation, CLI/MCP References, Skill Bundle & `llms.txt` Twins**: Actionable self-repairing Cypher diagnostic hints, `lattice docs` & `lattice docs install-skill`, MCP `lattice://docs/*` resources and prompts, wheel/npm-bundled `LLM_REFERENCE.md`, `context7.json`, and raw `.md` page twins + scoped `llms-*.txt` bundles on `docs.latticedb.org`.

## Highlights

- **Language-Agnostic Temporal & Provenance Primitives (`src/graph/temporal_memory.zig`)**:
  - `upsert_node_by_key` / `upsertNodeByKey` / `lattice_node_upsert_by_key`: O(1) idempotent create-or-update enforcing a declared `(Label, key)` `PropertyIndex` (`MissingIndex` when undeclared so workloads never silently degrade to $O(N)$ scans).
  - `assert_temporal_edge` / `assertTemporalEdge` / `lattice_edge_assert_temporal`: Closes active outgoing `edge_type` intervals to `valid_from_ms` (`[valid_from, valid_to)` alignment with Cypher `MATCH ... AS OF`), coalescing same-target assertions in place when `coalesce_same_target` is enabled.
  - `forget_closure` / `forgetClosure` / `lattice_forget_closure`: Transitive cascade invalidation over owned-child (`HAS_CHUNK`) and provenance (`EVIDENCED_BY`, `DERIVED_FROM`, `COMPILED_FROM`) edges in `.tombstone` (purges global/scoped HNSW vectors and BM25 postings while keeping audit structure) or `.hard_delete` modes.
  - Pre-filtered search (`vector_search_filtered`, `fts_search_filtered`, and `filter_property`/`filter_value` + `window_start_ms`/`window_end_ms` in `retrieveContext` v4 and `CALL db.retrieveContext`) prevents high-volume tenants from starving low-selectivity tenants out of top-$K$ candidate pools.
- **Encrypted-at-Rest Vaults (`src/storage/encrypted_vfs.zig`)**:
  - Wraps any `Vfs` (`PosixVfs`, `MemoryVfs`) transparently underneath `PageManager`, `WalManager`, `CheckpointManager`, and `backup()`.
  - Uses Zig `std.crypto.aead.chacha_poly.XChaCha20Poly1305` and HKDF-SHA256 key derivation with zero external crypto dependencies (`OpenSSL` / `libsodium` not required).
- **Concurrent Cross-Process Readers**:
  - Writer processes hold exclusive byte `[0, 1)` while deferring passive/auto main-file checkpoint flushes whenever any reader process holds shared byte `[1, 2)` (keeping committed transactions safely readable from `-wal` via `OverlayVfs`).
- **Built-In CSR Graph Analytics (`src/graph/analytics.zig`)**:
  - Materializes compact `out_offsets`/`out_targets` and `in_offsets`/`in_sources` CSR arrays directly inside the active MVCC read snapshot, optionally filtered by `label` and `relationshipType`, powering global PageRank, Leiden, Louvain, Weakly Connected Components, and degree centrality in single-digit milliseconds.

## API Notes

- **C API (`include/lattice.h`, additive & ABI-compatible)**:
  - `lattice_open_encrypted`
  - `lattice_node_has_vector`, `lattice_node_upsert_by_key`
  - `lattice_temporal_edge_options`, `lattice_edge_assert_temporal`
  - `lattice_forget_mode`, `lattice_forget_closure_options`, `lattice_forget_closure`
  - `lattice_vector_search_filtered`, `lattice_vector_search_filtered_txn`, `lattice_fts_search_filtered`, `lattice_fts_search_filtered_txn`
  - `lattice_context_options_v4`, `lattice_retrieve_context_v4`, `lattice_retrieve_context_txn_v4`
- **Cypher Procedures**:
  - `CALL algo.pageRank([options])`, `CALL algo.leiden([options])`, `CALL algo.louvain([options])`, `CALL algo.wcc([options])`, `CALL algo.degree([options])`
  - `CALL db.retrieveContext(query[, options])` extended with `windowStartMs`, `windowEndMs`, `windowStrict`, `filterProperty`, `filterValue`
- **CLI & MCP**:
  - `lattice docs [overview|cypher|python|typescript|java|go|swift|all|list]` and `lattice docs install-skill [dir]`
  - `--encryption-key=<secret>` (and `LATTICE_ENCRYPTION_KEY` environment fallback) across database commands
  - `--read-only` on `lattice query` and `lattice exec` for live cross-process WAL snapshot inspection

## Upgrade Notes

- **No file format change and no migration.** Unencrypted Format-5 `.ltdb` databases remain 100% compatible with 0.20–0.23; databases created with `--encryption-key` / `encryption_key` use the `"LENC"` AEAD container header and require LatticeDB 0.24.0+ with the matching key.

## Validation Notes

- Cross-compiled `core`, `shared`, `jni`, and `cli` across `x86_64-linux-gnu`, `aarch64-linux-gnu`, `x86_64-macos`, `aarch64-macos`, `x86_64-windows-gnu`, and `aarch64-windows-gnu`, plus `zig build wasm` (`wasm32-wasi`).
- Zig library & unit tests (`1,156` passed), crash-recovery suite (`89` passed), integration tests (cross-process WAL snapshot readers, CSR analytics, temporal/provenance durability, encrypted vaults), Rust SDK (`6` integration + `2` doctests), WASM SDK (`7` suites), Python (`pytest`, `ruff`, `mypy`), TypeScript (`tsc`, `eslint`, `jest`), agent-doc verification (`verify_agent_docs.py`), and 23-file version consistency check passed.
