# Benchmarks

Every number on this page was measured through the public C API (`include/lattice.h` linked against a `ReleaseFast` build of `liblattice`), the exact surface applications and language bindings call, using LatticeDB's default durability settings unless a row explicitly states otherwise. The harness is `tests/benchmark/capi_bench.c`; reproduction commands are under [Reproducing](#reproducing).

| Environment | Details |
|---|---|
| **Version** | LatticeDB **0.21** (`ReleaseFast`, format 5); 1M-vector scaling rows carried forward from the `ReleaseFast` M5 vector suite |
| **Machine** | Apple M5, 10 cores, 24 GB RAM, internal SSD, macOS 26.5 |
| **Date** | 2026-12-26 (core, options, traversal, bulk, and hybrid suites); 1M vector cache sweep measured on the same Apple M5 |
| **Defaults** | Write-ahead log enabled; `sync_mode = full` (`fsync` on every commit; `full_fsync = off`); `100 MB` page cache; `changefeed = all` (records every mutation); automatic checkpoint every 3,200 WAL frames |
| **Methodology** | Fresh process and fresh database per run; 5 runs per row (3 for bulk loads and hybrid builds). Figures report the **median across runs**, with `[min–max]` run spreads in brackets |

## Writes

A commit measures everything from `lattice_begin` through the return of `lattice_commit`, including WAL frame serialization and `fsync`, so the transaction is crash-durable when the call returns. Each node carries label `Person` and two properties (`uid` integer and `name` string).

| Single-operation durable commits (20,000 commits/run) | p50 | p99 | p99.9 | Mean throughput |
|---|---:|---:|---:|---:|
| Create one node, one commit (`sync_mode = full`) | **39.8 µs** [38.2–48.9] | 75 µs [57–1,342] | 2.8 ms [0.09–3.2] | 13,800/s [8,000–19,800] |
| Create one edge (100K nodes present), one commit | **43.0 µs** [41.4–45.1] | 80 µs [62–98] | 0.30 ms [0.12–1.0] | 20,900/s [13,200–22,100] |
| Create one node, one commit (`sync_mode = normal`) | **5.4 µs** [5.4–5.5] | 11.5 µs [11.2–12.0] | 25.6 µs [20.8–27.4] | **145,200/s** [143,700–146,800] |

About one commit in 3,200 triggers an automatic passive checkpoint flushing dirty WAL pages to the main database file; those checkpoints plus occasional macOS SSD flush stalls account for `p99.9` and mean throughput variance under `sync_mode = full`.

### Batched writes

$N$ nodes or edges per transaction (`200,000` total nodes, `500,000` total edges across `100,000` existing nodes), commits and `fsync` included:

| Batch size | `lattice_batch_insert_nodes` (1 call/txn) | Txn p50 | 3-call C API (`create` + 2x `set_property`) | Edges/s (100K nodes) |
|---:|---:|---:|---:|---:|
| **100** | — | 0.14 ms | **558,000/s** [362K–560K] | — |
| **1,000** (defaults, `changefeed = all`) | **953,000/s** [932K–969K] | **0.83 ms** | **802,000/s** [743K–855K] | **458,000/s** [450K–469K] |
| **10,000** (defaults, `changefeed = all`) | **961,000/s** [933K–973K] | **8.24 ms** | **911,000/s** [892K–913K] | **543,000/s** [525K–551K] |
| **1,000** (`changefeed = off`, WAL + `fsync = full` **on**) | **2,087,000/s** [1.92M–2.24M] | **0.42 ms** | — | — |

Why the `changefeed = off` row is more than twice as fast even with full WAL + `fsync` durability still enabled: under LatticeDB's default `changefeed = all`, creating a `Person {uid, name}` node writes the node B+Tree, the label index B+Tree, **and four durable CDC records** (`node.insert`, `node.label_add`, and two `node.property_set` events) into `stream_events` plus their WAL log payloads. Turning the changefeed off when CDC consumers are not needed cuts commit work to the node record + label index, exceeding **2.08M nodes/s** (faster than SQLite's `1.82M rows/s` on the same machine).

### Bulk load (1M nodes + 2M edges)

Loading `1,000,000` `Person` nodes followed by `2,000,000` random `KNOWS` edges in batches of `10,000`, including final `lattice_close` flush (median of 3 runs):

| Configuration | Batch size | Total time | Nodes phase | Edges phase | Close | File size | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Defaults** (`WAL = on, fsync = full, changefeed = all, 100 MB cache`) | 10,000 | **20.1 s** [20.0–20.3] | **1.10 s** | 18.9 s | <0.01 s | 451 MB | 122 MB |
| **[Bulk-load recipe](../configuration/durability.md#bulk-loading)** (`WAL = off, changefeed = off, 1 GB cache`) | 10,000 | **5.14 s** [5.02–5.29] | **0.32 s** (`3.1M/s`) | 4.35 s | 0.46 s | 315 MB | 1.05 GB |

## Point lookups

`100,000` `Person` nodes with a declared property index on `Person.uid`, closed, reopened, and warmed in the 100 MB buffer pool (20,000 uniformly random lookups per run):

| Operation | p50 | p99 |
|---|---:|---:|
| `lattice_node_get_property` (inside an open read transaction) | **0.24 µs** | 0.30 µs |
| Begin read transaction + `lattice_node_get_property` + commit | **0.41 µs** | 0.53 µs |
| Cypher `MATCH (n) WHERE id(n) = $id RETURN n.name` (prepared) | **1.33 µs** | 1.83 µs |
| Cypher `MATCH (n:Person {uid: $uid}) RETURN n.name` (prepared) | **2.46 µs** | 3.25 µs |
| Cypher `MATCH (n:Person {uid: $uid}) RETURN n.name` (prepare + execute + free each call) | **2.54 µs** | 3.33 µs |

## Graph traversal

`Person` nodes with `5` random outgoing `KNOWS` edges each (`50,000` edges at 10K; `500,000` edges at 100K), anchored via the `Person.uid` index (2,000 timed queries per run):

| Query | 10K nodes: p50 | p99 | 100K nodes: p50 | p99 | Mean result |
|---|---:|---:|---:|---:|---:|
| `lattice_edge_get_outgoing` (C API, read txn included) | **0.63 µs** | 0.92 µs | **0.79 µs** | 1.17 µs | 5 edges |
| `(a:Person {uid: $uid})-[:KNOWS]->(b) RETURN count(b)` | **2.7 µs** | 5.3 µs | **5.0 µs** | 8.9 µs | 5 paths |
| 2 hops, `RETURN count(c)` | **4.6 µs** | 7.1 µs | **9.7 µs** | 15.6 µs | 25 paths |
| 2 hops, `RETURN count(DISTINCT c)` | **5.5 µs** | 7.1 µs | **8.0 µs** | 14.3 µs | ~25 nodes |
| 3 hops, `RETURN count(d)` | **14.5 µs** | 18.3 µs | **23.2 µs** | 33.2 µs | 125 paths |
| `-[:KNOWS*1..5]->(b) RETURN count(b)` (path enumeration) | **489 µs** | 530 µs | **630 µs** | 716 µs | 3,905 paths |
| `-[:KNOWS*1..5]->(b) RETURN count(DISTINCT b)` (`O(V + E)` BFS reachability) | **689 µs** | 763 µs | **919 µs** | 1.05 ms | 3,107 / 3,811 nodes |

Plain `*1..5` enumerates every distinct relationship path (~0.16 µs/path). Adding `DISTINCT` on the target endpoint activates LatticeDB's single-visit `O(V + E)` BFS reachability operator so vertices reached at an earlier hop are never re-expanded (3.45x–3.6x faster than SQLite's recursive CTE `UNION`; see [Competitive Analysis](./competitive-analysis.md)).

## Hybrid retrieval & GraphRAG

`10,000` and `100,000` `Chunk` nodes, each carrying a 50-word Zipf document (`Chunk.text` BM25 index), a 128-d clustered unit embedding (`VSQ8` + exact `f32` HNSW index, `ef_search = 64`), and `5` outgoing edges (`--suite hybrid`, median of 3 runs):

| Operation | 10K chunks: p50 | p99 | 100K chunks: p50 | p99 |
|---|---:|---:|---:|---:|
| **BM25 top-10** (2-word query) | **11.5 µs** | 55.7 µs | **92.0 µs** | 663 µs |
| **128-d HNSW top-10 + 1-hop neighbor expansion** | **81.8 µs** | 114 µs | **160 µs** | 250 µs |
| **Hybrid BM25 (top-20) + HNSW (top-20) + RRF + 2-hop expansion** | **119 µs** | 177 µs | **338 µs** | 926 µs |
| **One-call `lattice_retrieve_context`** (BM25 + HNSW + RRF + Local PPR + induced edges + 1,500-token prompt text) | **6.76 ms** | 7.77 ms | **12.1 ms** | 14.8 ms |

## Full-text search

50-word documents sampled from a 5,000-word Zipf vocabulary, indexed on `Doc.text` (top-10 BM25 queries over vocabulary ranks 20..2,000):

| Metric | 10,000 documents | 100,000 documents |
|---|---:|---:|
| Single-word query: p50 / p99 | **8.5 µs** / 103 µs | **104 µs** / 1.2 ms |
| Two-word query (conjunctive): p50 / p99 | **9.0 µs** / 70 µs | **78 µs** / 0.70 ms |
| File size (format 5, including text + positional postings + CDC) | 31 MB | 141 MB |

## Vector search

128-dimensional cosine vectors (`m = 16, ef_construction = 200, ef_search = 64`), top-10 ANN with two-tier `VSQ8` hot navigation and exact `f32` branch-and-bound rescoring; recall@10 verified against exact brute-force search over 200 queries:

| Vectors | Search p50 (100 MB default cache) | p99 | Search p50 (2 GB cache) | Recall@10 | File size | Process footprint (100 MB cache) |
|---:|---:|---:|---:|---:|---:|---:|
| **1,000** | **35 µs** | 42 µs | — | 100% | 1.2 MB | 3 MB |
| **10,000** | **66 µs** | 73 µs | — | 98.6% | 11 MB | 13 MB |
| **100,000** | **122 µs** | 192 µs | — | 98.3% | 108 MB | 108 MB |
| **1,000,000** | **1.34 ms** | 3.1 ms | **0.21 ms** (`0.46 ms` p99) | 95.6% | 1,074 MB | 185 MB (`1.1 GB` w/ 2 GB cache) |

### `ef_search` latency vs recall trade-off

| `ef_search` | 10,000: mean | recall@10 | 100,000: mean | recall@10 | 1,000,000 (100 MB cache): mean | recall@10 |
|---:|---:|---:|---:|---:|---:|---:|
| 16 | 28 µs | 92.0% | 55 µs | 90.7% | 0.71 ms | 72.5% |
| 32 | 44 µs | 97.0% | 86 µs | 96.3% | 1.05 ms | 87.7% |
| **64 (default)** | **67 µs** | **98.6%** | **123 µs** | **98.3%** | **1.54 ms** | **95.6%** |
| 128 | 100 µs | 98.9% | 180 µs | 98.5% | 2.0 ms | 98.4% |
| 256 | 154 µs | 98.9% | 266 µs | 98.5% | 2.5 ms | 98.5% |

## Developer benchmarks

`zig build benchmark`, `vector-benchmark`, `graph-benchmark`, `sqlite-benchmark`, `storage-benchmark`, and `fts-benchmark` exercise internal Zig subsystems directly for profiling engine changes and are intentionally excluded from published user-facing comparisons.

## Reproducing

From the repository root on an idle machine (requires Zig, Python 3, and system `libsqlite3`):

```bash
zig build capi-benchmark                                         # core, options, vector (1K–100K), and SQLite suites
zig build capi-benchmark -- --suite hybrid                       # head-to-head Hybrid BM25 + HNSW + Graph vs SQLite
zig build capi-benchmark -- --suite vector-1m                    # 1M-vector build & search suite
zig build capi-benchmark -- --list                               # inspect every benchmark row and CLI flag
zig build capi-benchmark -- --suite core --json run.json         # save raw multi-run JSON
python3 tests/benchmark/capi_bench.py compare old.json run.json  # diff two benchmark runs
```
