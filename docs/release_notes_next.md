# LatticeDB Next Release Notes

Use this file as the draft for the next release after `0.20.0`.

## Summary

- Added scoped per-`(Label, property)` two-tier HNSW (`VSQ8` + exact `f32`) vector indexes, allowing multiple embeddings per node and per database with independent dimensions, distance metrics, and HNSW parameters.
- Added non-blocking online hot backup (`lattice_database_backup` and `db.backup(...)`) across the C API and Python, TypeScript, Go, and Java bindings, allowing standalone point-in-time snapshots while concurrent read queries and read-only transactions continue without blocking.

## Highlights

- **Scoped Per-`(Label, property)` Vector Indexes**:
  - Declare any number of node vector indexes on `(label, property)` pairs, each with its own `dimensions`, `metric` (`cosine`, `euclidean`, `dot_product`), `m`, and `ef_construction`, backed by the persistent `VectorCatalog` (`VDEF`) and two-tier `VSQ8` + `f32` `HnswIndex`.
  - Store multiple vectors on a single node via Cypher (`CREATE`, `MERGE`, `SET n.title_vec = $v`, `REMOVE n.title_vec`) or transactional `set_vector(node_id, key, vec)` / `get_vector` / `remove_vector`.
  - Query scoped vector indexes directly through `WHERE n.prop <=> $q < threshold`, `ORDER BY n.prop <=> $q LIMIT k`, `CALL db.indexes()`, and direct binding APIs, while preserving full backward compatibility and coexistence with the database-wide `embedding` index.
  - Full WAL crash-recovery rebuild and `lattice check` two-tier verification across all declared scoped vector indexes.
- **Non-Blocking Online Hot Backup**:
  - Exposed `lattice_database_backup` (`lattice_backup_stats`) in the C API and `db.backup(...)` across Python, TypeScript (asynchronous Koffi worker execution), Go, and Java.
  - Uses brief exclusive quiescing followed by a lock downgrade to shared-read mode (`DbRwLock`) while streaming pages to `<dest>.partial`, `fsync`ing, atomically renaming into place, and syncing the parent directory—allowing multi-threaded readers and open read-only transactions to run concurrently without blocking while writers wait cleanly.

## API Notes

- **C API (`include/lattice.h`)**:
  - `lattice_node_vector_index_create`, `lattice_node_vector_index_drop`, `lattice_node_vector_index_exists`
  - `lattice_vector_search_index`, `lattice_vector_search_index_txn`
  - `lattice_node_set_vector`, `lattice_node_get_vector`, `lattice_node_remove_vector` now accept any property key matching a declared scoped vector index on one of the node's labels (in addition to `"embedding"` / `""` / `NULL` for the global index).
  - `lattice_backup_stats` and `lattice_database_backup(db, dest_path, stats_out)`
- **Python**:
  - `db.create_node_vector_index(label, prop, dimensions, *, metric="cosine", m=16, ef_construction=200)`, `db.drop_node_vector_index(label, prop)`, `db.has_node_vector_index(label, prop)`
  - `db.vector_search(vector, *, k=10, ef_search=64, label=None, prop=None)` and `txn.vector_search(...)`
  - `db.backup(dest_path) -> BackupStats`
- **TypeScript**:
  - `await db.createNodeVectorIndex(label, property, dimensions, options?)`, `await db.dropNodeVectorIndex(label, property)`, `await db.hasNodeVectorIndex(label, property)`
  - `await db.vectorSearch(vector, { k?, efSearch?, label?, property? })` and `await txn.vectorSearch(...)`
  - `await db.backup(destPath) -> Promise<BackupStats>`
- **Go**:
  - `db.CreateNodeVectorIndex(label, property, dimensions, VectorIndexOptions{...})`, `db.DropNodeVectorIndex(label, property)`, `db.HasNodeVectorIndex(label, property)`
  - `db.VectorSearchIndex(label, property, vector, opts)` / `VectorSearchOptions{Label, Property}` and `tx.VectorSearchIndex(...)`
  - `db.Backup(destPath) -> (BackupStats, error)`
- **Java**:
  - `db.createNodeVectorIndex(label, property, dimensions, VectorIndexOptions)`, `db.dropNodeVectorIndex(label, property)`, `db.hasNodeVectorIndex(label, property)`
  - `db.vectorSearch(label, property, vector, opts)` and `tx.queryVector(label, property, vector, opts)`
  - `db.backup(String | Path) -> BackupStats`

## Upgrade Notes

- Databases that declare scoped per-`(Label, property)` vector indexes raise the format-5 minimum reader flag `scoped_vector_indexes` so older releases refuse to open them with an explicit version error rather than misinterpreting `VDEF` catalog records. Databases that do not declare scoped vector indexes remain readable by existing format-5 readers.

## Validation Notes

- `zig build && zig build test && zig build integration-test && zig build crash-test`
- Python: `pytest`, `ruff check`, `mypy`
- TypeScript: `npm run build`, `npm run lint`, `npm test`
- Go: `go test -tags repolocal ./...`
- Java: JNI bridge compiled and linked cleanly with `-Wall -Wextra -Werror`
