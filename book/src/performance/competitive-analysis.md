# Competitive Analysis

This page separates two kinds of performance data and never mixes them in the same table:

- **Measured here (head to head).** LatticeDB and SQLite running on the exact same machine, over identical deterministically generated datasets, each through its own public C API with matching durability settings (`WAL` + `fsync` on every commit, `100 MB` page cache), inside a single reproducible benchmark binary (`zig build capi-benchmark`). These are the comparative numbers this project stands behind.
- **Cited from others.** Figures published by other database vendors and independent authors on their own hardware, datasets, and configurations. They are listed separately with links to their original sources for order-of-magnitude orientation only.

## Measured here: LatticeDB and SQLite

Measured on **2026-12-26** on an **Apple M5** (10 cores, 24 GB RAM, internal SSD, macOS 26.5) comparing **LatticeDB 0.21** (`ReleaseFast`) and **SQLite 3.51.0** (system `libsqlite3`).

**Shared durability and cache configuration:**
- Write-ahead logging enabled on both (`enable_wal = true` / `PRAGMA journal_mode=WAL`).
- Synchronous log flush on every commit (`sync_mode = full` / `PRAGMA synchronous=FULL`, plain `fsync` with `fullfsync = OFF` on both).
- `100 MB` page cache on both (`cache_size_mb = 100` / `PRAGMA cache_size = -102400`).
- Read queries execute as prepared statements inside an explicit read transaction (`lattice_begin(..., READ_ONLY)` / `BEGIN ... COMMIT`).
- Reproduce with:
  ```bash
  zig build capi-benchmark -- --suite core --suite options --suite sqlite --suite hybrid
  ```

### 1. OLTP writes, batch ingestion, lookups, and graph traversal

Dataset: `Person` nodes/rows with an indexed integer `uid` and short string `name` (`person-<uid>`), plus `5` outgoing `KNOWS` edges per node to deterministic pseudo-random targets (`knows(src, dst)` indexed on `src` in SQLite). Medians of **5 fresh-process runs** (20,000 single commits; 200,000 batch inserts; 20,000 point lookups; 2,000 traversals per run):

| Workload | LatticeDB 0.21 | SQLite 3.51.0 | Ratio |
|---|---:|---:|---:|
| **One insert, one durable `fsync` commit (p50)** | 39.8 µs | 37.5 µs | ~1.0x (parity) |
| **One insert, one `normal` commit (p50)** | **5.4 µs** | 9.8 µs | **1.8x faster** |
| **Batch inserts, 1,000/txn (`changefeed=off`, WAL + `fsync`)** | **2,087,000/s** | 1,820,000/s | **1.15x faster** |
| **Batch inserts, 1,000/txn (default `changefeed=all`, WAL + `fsync`)** | 953,000/s | *(no built-in CDC)* | Writes 4 CDC events/node |
| **Batch inserts, 1,000/txn (3 separate C calls/node, `changefeed=all`)** | 802,000/s | — | `create` + 2x `set_property` |
| **Point lookup by indexed `uid`, 100K (p50)** | **2.5 µs** (Cypher) | 2.8 µs | **1.1x faster** (`0.24 µs` C API by ID) |
| **1-hop count, 10K nodes / 50K edges (p50)** | 2.7 µs | 2.7 µs | 1.0x (tie) |
| **2-hop count, 10K nodes / 50K edges (p50)** | **4.6 µs** | 5.5 µs | **1.2x faster** |
| **3-hop count, 10K nodes / 50K edges (p50)** | 14.5 µs | 14.0 µs | 1.0x (tie) |
| **`*1..5` path count, 10K nodes (`3,904` paths, p50)** | **489 µs** | 1,056 µs | **2.2x faster** |
| **`*1..5` `DISTINCT` reachability, 10K (`3,107` nodes, p50)** | **689 µs** | 2,483 µs | **3.6x faster** |
| **1-hop count, 100K nodes / 500K edges (p50)** | 5.0 µs | **3.7 µs** | SQLite 1.35x (`0.79 µs` Lattice C API) |
| **2-hop count, 100K nodes / 500K edges (p50)** | 9.7 µs | 9.3 µs | ~1.0x (tie) |
| **2-hop `DISTINCT` end nodes, 100K (p50)** | **8.0 µs** | 18.2 µs | **2.3x faster** |
| **3-hop count, 100K nodes / 500K edges (p50)** | **23.2 µs** | 30.1 µs | **1.3x faster** |
| **`*1..5` path count, 100K nodes (`3,905` paths, p50)** | **630 µs** | 1,417 µs | **2.25x faster** |
| **`*1..5` `DISTINCT` reachability, 100K (`3,811` nodes, p50)** | **919 µs** | 3,168 µs | **3.45x faster** |

**Key takeaways on core OLTP & traversal:**
- **Why batch inserts closed a 4.5x gap and surpassed SQLite:** Earlier releases (`0.17.0`–`0.19.0`) inserted `332K`–`408K` nodes/s because every insert re-descended the B+Tree from root, scanned leaf slot arrays linearly, deep-cloned staging overlay structs, and emitted separate WAL headers per property. With pinned `BatchInsertCursor` leaf runs, zero-copy right-edge leaf splits, `TxnOverlay` arena staging, chunk-packed WAL batch records, and single-call `lattice_batch_insert_nodes`, LatticeDB now reaches **2.09M nodes/s** (`419 µs` per 1,000-node commit) when `changefeed=off` (matching SQLite's exact durability and index work: WAL + `fsync` + primary record + 1 secondary/label index), and **953K nodes/s** with `changefeed=all` while also persisting 4 durable CDC events per node.
- **Why `DISTINCT` reachability is 3.5x faster:** For `MATCH (a:Person {uid: $uid})-[:KNOWS*1..5]->(b) RETURN count(DISTINCT b)`, LatticeDB executes a single-visit `O(V + E)` breadth-first reachability operator so already-visited vertices are never re-expanded. SQLite's `WITH RECURSIVE ... UNION` must hash and deduplicate `(node, depth)` tuples at every recursion depth before computing `count(DISTINCT node)`.

### 2. Hybrid retrieval & GraphRAG (BM25 + 128-d Vector + Graph)

Dataset (`--suite hybrid`): `10,000` and `100,000` `Chunk` entities, each carrying a 50-word Zipf-distributed text document (5,000-word vocabulary), a 128-dimensional clustered unit vector, and `5` random outgoing edges, built from the exact same RNG seed.
- **LatticeDB** indexes `Chunk.text` with its native positional BM25 index and embeddings with its native two-tier `VSQ8` + exact `f32` HNSW index (`m = 16, ef_construction = 200, ef_search = 64`).
- **SQLite** indexes `chunk.text` with its built-in C **external-content FTS5** virtual table (`bm25(chunk_fts)`), stores `float[128]` blobs in `chunk.vec`, evaluates vector similarity via an in-process `ReleaseFast`-compiled `SQLITE_DETERMINISTIC` C `cosine_dist` scalar function (the same execution mechanism used by brute-force SQLite C vector extensions, with zero FFI marshaling overhead), and expands neighbors via indexed `knows(src)` SQL queries.

Medians of **3 fresh-process runs** (500 timed queries at 10K, 200 timed queries at 100K):

| Workload | LatticeDB (10K) | SQLite (10K) | LatticeDB (100K) | SQLite (100K) | 100K Advantage |
|---|---:|---:|---:|---:|---:|
| **BM25 lexical top-10** (2-word query, p50 / p99) | **11.5 µs** / 56 µs | 31.7 µs / 91 µs | **92.0 µs** / 663 µs | 133 µs / 827 µs | **1.45x faster** |
| **128-d Vector top-10 + 1-hop graph** (p50 / p99) | **81.8 µs** / 114 µs | 1.01 ms / 1.39 ms | **160 µs** / 250 µs | 23.1 ms / 25.9 ms | **144x faster** |
| **Hybrid BM25 (20) + Vector (20) + RRF + 2-hop** (p50 / p99) | **119 µs** / 177 µs | 1.10 ms / 1.20 ms | **338 µs** / 926 µs | 25.1 ms / 37.6 ms | **74x faster** |
| **One-call `retrieveContext`** (BM25 + HNSW + RRF + Local PPR + induced edges + token-budgeted text, p50 / p99) | **6.76 ms** / 7.77 ms | *Not supported* | **12.1 ms** / 14.8 ms | *Not supported* | Native GraphRAG |
| **Corpus + index build time** | 3.30 s | **0.10 s** | 43.5 s | **1.30 s** | SQLite builds no ANN index |
| **On-disk database size** | 49.3 MB | **12.5 MB** | 324 MB | **126 MB** | HNSW + positional FTS + CDC |

**Reading the hybrid trade-off plainly:**
- SQLite ingests vector blobs quickly (`1.30 s` at 100K) and writes a smaller file (`126 MB`) because it constructs no vector proximity index and keeps no changefeed. Every semantic query must therefore scan all $N$ embeddings linearly (`1.01 ms` at 10K -> `23.1 ms` at 100K -> `~230 ms` at 1M).
- LatticeDB pays the HNSW construction and storage cost once at write time (`43.5 s`, `324 MB` including positional BM25 postings and full CDC history) so interactive agent and RAG queries stay **sub-millisecond (`160 µs`–`338 µs`)** at 100K chunks — and even full Personalized PageRank + subgraph induction + prompt assembly (`12.1 ms`) finishes in half the time of SQLite's linear vector scan alone.

*(Historical note: pre-0.17 editions of this page compared SQLite against internal Zig calls over an in-memory adjacency cache with WAL disabled; those numbers remain withdrawn. Every LatticeDB figure above goes through `include/lattice.h` with WAL and `fsync` enabled.)*

## Cited from others

Collected from vendor documentation and third-party benchmarks for order-of-magnitude context. None of these figures was measured on our hardware or datasets; compare them only with that caveat in mind. LatticeDB's standalone tables live on [Benchmarks](./benchmarks.md).

### Point lookups

| System | Published figure | Source |
|---|---|---|
| RocksDB (in-memory workload) | 0.14 µs | [RocksDB wiki](https://github.com/facebook/rocksdb/wiki/RocksDB-In-Memory-Workload-Performance-Benchmarks) |
| SQLite (in-memory) | ~0.2 µs | [Turso blog](https://turso.tech/blog/microsecond-level-sql-query-latency-with-libsql-local-replicas-5e4ae19b628b) |
| SQLite (WAL, on disk) | 3 µs (p90) | [marending.dev](https://marending.dev/notes/sqlite-benchmarks/) |
| Neo4j (networked server) | 28 ms (p99) | [Memgraph comparison](https://memgraph.com/blog/memgraph-vs-neo4j-performance-benchmark-comparison) |

### Vector search, 10 nearest neighbours at ~1M vectors

| System | Published figure | Type | Source |
|---|---|---|---|
| FAISS HNSW (single thread) | 0.5–3 ms | In-memory library | [FAISS wiki](https://github.com/facebookresearch/faiss/wiki/Indexing-1M-vectors) |
| Weaviate | 1.4 ms mean, 3.1 ms p99 | Server | [Weaviate benchmarks](https://docs.weaviate.io/weaviate/benchmarks/ann) |
| Qdrant | ~1–2 ms | Server | [Qdrant benchmarks](https://qdrant.tech/benchmarks/) |
| Milvus + SQ8 | 2.2 ms p99 | Server | [VectorDBBench](https://zilliz.com/vdbbench-leaderboard) |
| pgvector HNSW | ~5 ms at 99% recall | Postgres extension | [Jonathan Katz](https://jkatz05.com/post/postgres/pgvector-performance-150x-speedup/) |
| LanceDB | 3–5 ms | Embedded columnar | [LanceDB benchmark post](https://medium.com/etoai/benchmarking-lancedb-92b01032874a) |
| Chroma | 4–5 ms mean | Embedded / server | [Chroma docs](https://docs.trychroma.com/guides/deploy/performance) |
| Pinecone P2 | ~15 ms (including network) | Managed cloud | [Pinecone blog](https://www.pinecone.io/blog/dedicated-read-nodes/) |
| `sqlite-vec` (brute force) | 17 ms | SQLite extension | [Alex Garcia](https://alexgarcia.xyz/blog/2024/sqlite-vec-stable-release/index.html) |

For LatticeDB's own 1M-vector measurements (`0.21 ms` p50 warm with a 2 GB cache; `1.34 ms` p50 out-of-core inside the default 100 MB cache at `185 MB` RSS) alongside these systems, see [Benchmarks — Vector search](./benchmarks.md#vector-search) and [LatticeDB vs Vector Databases](../comparisons/vs-vector-databases.md#1m-vector-10-nn-latency-comparison).

### Graph traversal & full-text search

| System | Published figure | Source |
|---|---|---|
| Kùzu (archived October 2025) | 19 ms (2-hop, 100K nodes) | [The Data Quarry](https://thedataquarry.com/blog/embedded-db-2/) |
| Neo4j | 10 ms (1M nodes) | [Neo4j blog](https://neo4j.com/news/how-much-faster-is-a-graph-database-really/) |
| SQLite FTS5 | < 6 ms | [SQLite Cloud](https://blog.sqlite.ai/real-time-full-text-site-search-with-sqlite-fts5-extension) |
