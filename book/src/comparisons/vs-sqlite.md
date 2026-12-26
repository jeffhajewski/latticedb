# LatticeDB vs SQLite

SQLite is LatticeDB's closest design ancestor: one portable file, no server process, ACID write-ahead logging, and a small C library you link directly into your application. The difference is what the engine indexes and executes natively. SQLite organizes rows into B-Tree tables queried with SQL; LatticeDB organizes labeled nodes and relationships alongside two-tier HNSW vector indexes, BM25 inverted indexes, Personalized PageRank, and durable change streams inside the same file.

This is the comparison we measure head to head on the same machine, over identical generated datasets, through each engine's public C API with matching durability (`WAL` + `fsync` on every commit, `100 MB` page cache):

```bash
zig build capi-benchmark -- --suite core --suite options --suite sqlite --suite hybrid
```

## When SQLite is the right answer

Start here, because for most general-purpose local storage it is.

- **Your data is tabular.** User accounts, settings, billing ledgers, event logs, time series. If your queries are filters, projections, and aggregations over rows, SQLite is simpler, smaller on disk, and just as fast.
- **Multiple OS processes access the same file concurrently.** SQLite in WAL mode coordinates readers and writers across separate processes. LatticeDB enforces an exclusive file lock for one owning process (supporting parallel multi-core read threads alongside a single writer inside that process).
- **Ubiquity and long-term archival stability.** SQLite ships in every OS, browser, and mobile runtime, with decades of ORMs, Litestream/LiteFS replication ecosystems, and battle-tested stability.

If relationships in your data are an occasional two-table foreign-key join and you do not need approximate nearest-neighbor vector search or graph ranking, use SQLite.

## Head-to-head: OLTP writes, lookups, and graph traversal

Measured on an Apple M5 (10 cores, 24 GB RAM, macOS 26.5, 2026-12-26) comparing **LatticeDB 0.21** (`ReleaseFast`) and **SQLite 3.51.0**. Both engines run with WAL enabled, `fsync` on every commit (`sync_mode=full` / `PRAGMA synchronous=FULL`, `fullfsync=OFF`), and a `100 MB` page cache. The graph holds `Person` nodes (`uid` integer index + short `name`) with `5` random outgoing `KNOWS` edges per node. Figures are medians of 5 fresh-process runs.

| Workload | LatticeDB | SQLite | Notes |
|---|---:|---:|---|
| Single insert + durable `fsync` commit (p50) | **39.8 µs** | **37.5 µs** | Within run-to-run disk spread |
| Single insert + `normal` commit (p50) | **5.4 µs** | **9.8 µs** | OS-buffered WAL write (`1.8x` faster) |
| Batch insert, 1,000/txn (`changefeed=off`, WAL + `fsync`) | **2,087,000/s** | **1,820,000/s** | Apples-to-apples: node/row + 1 index, no CDC (`1.15x` faster) |
| Batch insert, 1,000/txn (default `changefeed=all`, WAL + `fsync`) | **953,000/s** | — | Also writes 4 durable CDC events/node (`802K/s` via 3-call C API) |
| Point lookup by indexed `uid`, 100K (p50) | **2.5 µs** | **2.8 µs** | Direct C API property read by node ID is **0.24 µs** |
| 1-hop count, 100K nodes / 500K edges (p50) | **5.0 µs** | **3.7 µs** | 5 neighbors; direct C API `get_outgoing` is **0.79 µs** |
| 2-hop count, 100K nodes / 500K edges (p50) | **9.7 µs** | **9.3 µs** | 25 paths |
| 2-hop `DISTINCT` end nodes, 100K (p50) | **8.0 µs** | **18.2 µs** | **2.3x faster** deduplication |
| 3-hop count, 100K nodes / 500K edges (p50) | **23.2 µs** | **30.1 µs** | 125 paths (**1.3x faster**) |
| `*1..5` path enumeration, 100K (`3,905` paths, p50) | **630 µs** | **1,417 µs** | Cypher `*1..5` vs recursive CTE `UNION ALL` (**2.25x faster**) |
| `*1..5` `DISTINCT` reachability, 100K (`3,811` nodes, p50) | **919 µs** | **3,168 µs** | Single-visit `O(V + E)` BFS vs recursive CTE `UNION` (**3.45x faster**) |

### What the OLTP and traversal numbers mean

1. **Batch inserts are now at parity — or faster when doing the same work.** Using `lattice_batch_insert_nodes` (or `batch_insert_nodes` / `batchInsertNodes` in the SDKs) with `changefeed=off` while keeping full WAL + `fsync` durability inserts **2.09M nodes/s** (`419 µs` per 1,000-node transaction) versus SQLite's **1.82M rows/s**. With LatticeDB's default `changefeed=all` enabled, the engine still sustains **953K nodes/s** while additionally writing and WAL-logging four replayable CDC events per node (something SQLite does not record).
2. **Short 1–2 hop joins are a tie; deep paths and `DISTINCT` reachability favor LatticeDB.** An indexed SQLite self-join is hard to beat for 1 or 2 hops. Beyond 2 hops, and especially on variable-length reachability (`MATCH (a)-[:KNOWS*1..5]->(b) RETURN count(DISTINCT b)`), LatticeDB switches to a dedicated single-visit `O(V + E)` BFS operator (`919 µs` at 100K), whereas SQLite's recursive CTE `UNION` must hash and sort intermediate `(node, depth)` tuples at every expansion depth (`3,168 µs`, **3.45x slower**).

## Head-to-head: Hybrid retrieval (BM25 + 128-d Vector + Graph)

Where the two engines diverge by orders of magnitude is the workload LatticeDB was built for: answering questions that combine **lexical BM25**, **semantic vector similarity**, and **multi-hop graph context**.

The `--suite hybrid` benchmark builds the exact same corpus in both databases (`10,000` and `100,000` `Chunk` entities, each carrying a 50-word Zipf document, a 128-d clustered unit vector, and `5` outgoing edges). SQLite uses its built-in C **external-content FTS5** index (`bm25(chunk_fts)`), an in-process `ReleaseFast`-compiled C `cosine_dist(vec, ?)` function over `float[128]` blobs (the exact execution model of brute-force SQLite vector extensions like `sqlite-vec`, with zero FFI overhead), and indexed SQL joins. LatticeDB uses its native BM25 index, two-tier `VSQ8` + exact `f32` HNSW index (`ef_search = 64`), and B+Tree adjacency. Medians of 3 runs:

| Hybrid workload | 10K chunks: LatticeDB | SQLite | 100K chunks: LatticeDB | SQLite | Speedup @ 100K |
|---|---:|---:|---:|---:|---:|
| **BM25 top-10** (2-word query, p50) | **11.5 µs** | 31.7 µs | **92.0 µs** | 133 µs | **1.45x** |
| **128-d Vector top-10 + 1-hop neighbors** (p50) | **81.8 µs** | 1,013 µs | **160 µs** | 23,103 µs | **144x** |
| **Hybrid BM25 + Vector + RRF + 2-hop graph** (p50) | **119 µs** | 1,098 µs | **338 µs** | 25,072 µs | **74x** |
| **One-call GraphRAG `retrieveContext`** (BM25 + HNSW + RRF + Local PPR + prompt assembly, p50) | **6.8 ms** | *N/A* | **12.1 ms** | *N/A* | Native primitive |
| **Corpus + index build time** | 3.3 s | **0.10 s** | 43.5 s | **1.30 s** | SQLite skips HNSW build |
| **Database file size** | 49.3 MB | **12.5 MB** | 324 MB | **126 MB** | HNSW + positional FTS + CDC |

The engineering trade-off is completely transparent in the last two rows:
- SQLite writes raw vector blobs in `1.3 s` (`126 MB` at 100K) because it builds **no approximate nearest-neighbor graph** and keeps **no CDC log** — and pays for that on every query with an `O(N)` vector scan (`23.1 ms` at 100K, scaling linearly toward `~230 ms` at 1M).
- LatticeDB invests upfront during ingestion to construct a persistent HNSW proximity graph (`VSQ8` hot tier + exact `f32` rescoring), positional BM25 postings, and durable changefeed (`43.5 s`, `324 MB` at 100K), delivering **sub-millisecond (`0.34 ms`) hybrid retrieval** and **12.1 ms full Personalized PageRank + token-budgeted GraphRAG prompt assembly** inside one query engine:

```cypher
MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
WHERE chunk.embedding <=> $query_vector < 0.3
  AND chunk.text @@ 'transaction isolation'
RETURN doc.title, author.name, chunk.text
ORDER BY chunk.embedding <=> $query_vector
LIMIT 10
```

## Capabilities SQLite has no built-in equivalent for

- **Copy-on-Write database branching (`fork` / `diff` / `mergeFork`).** Spin up an isolated writable in-memory fork of a live database in microseconds with zero upfront page copying, let an AI agent run speculative mutations or tool calls, inspect a structured `GraphDiff`, and either discard the fork or merge it back atomically.
- **One-call GraphRAG & Forward-Push Personalized PageRank.** `db.retrieveContext(...)` and `CALL algo.ppr(...)` fuse BM25 + HNSW seeds with hub-penalized graph diffusion, temporal validity filtering, and token-budgeted subgraph hydration in C/Zig.
- **Durable streams, consumer offsets, and `AutoEmbedder`.** Graph mutations and named event streams live in the same WAL-backed B+Trees, allowing `ChangefeedWorker` and `AutoEmbedder` pipelines to react to writes with crash-safe consumer offsets and built-in feedback-loop suppression.
- **Embedded Lattice Studio, MCP server & Prometheus metrics.** Run `lattice studio db.ltdb` for an instant local graph explorer, Context Lab, and slow-query profiler, or `lattice mcp db.ltdb` to expose knowledge-graph memory tools directly to Claude, Cursor, and MCP clients.

## Durability and crash testing

Both engines provide full ACID transactions over a write-ahead log. LatticeDB's crash suite (`zig build crash-test`) runs deterministic power-loss simulations over a fault-injecting virtual filesystem (`FaultVfs` / `DiskModel`), cutting simulated disk power across unsynced writes, partial multi-frame WAL records, checkpoints, and format upgrades to verify that every committed transaction survives and every torn uncommitted write rolls back cleanly.

## Summary

| Dimension | LatticeDB | SQLite |
|---|---|---|
| **Best at** | Connected data, hybrid BM25 + vector + graph retrieval, agent memory | Tabular OLTP, universal multi-process local storage |
| **Query language** | Cypher (`EXPLAIN`, `PROFILE`, `rrf()`, `algo.ppr`) | SQL |
| **Batch insert (1,000/txn, WAL + `fsync`)** | **2.09M/s** (`changefeed=off`) / **953K/s** (`changefeed=all`) | **1.82M/s** |
| **100K Hybrid BM25 + Vector + 2-hop** | **0.34 ms** (native HNSW + BM25) | **25.1 ms** (FTS5 + brute-force vector scan) |
| **CoW `fork` / `diff` / `merge`** | Native microsecond branching | None |
| **Durable streams & CDC** | Native streams + `__lattice_changes` | None |
| **Concurrency** | In-process multi-reader (`RwLock`), single writer | Multi-process multi-reader, single writer |
| **Built-in tooling** | `lattice studio`, `lattice mcp`, `lattice backup`, `/metrics` | `sqlite3` CLI + vast third-party ecosystem |
| **Maturity** | Modern Zig engine | 25+ years, deployed everywhere |
