# LatticeDB vs Kùzu and LadybugDB

Kùzu was the pioneer of modern embedded property-graph databases: Cypher, vector search, and full-text search in an in-process C++ library. In October 2025 its creators were acquired by Apple and [the repository was archived](https://github.com/kuzudb/kuzu). If you are still on Kùzu today, you are running unmaintained software, and this page outlines how the two active embedded alternatives — **LadybugDB** and **LatticeDB** — divide the space.

## What replaced Kùzu

The community forked Kùzu into [LadybugDB](https://github.com/ladybugdb/ladybug), continuing its columnar engine and expanding it toward a **graph lakehouse**: DuckDB storage interoperability, Arrow and Parquet zero-copy scans, and object-store backends. If you have an existing Kùzu codebase and want the closest schema and query-surface drop-in migration, LadybugDB is the most direct path.

LatticeDB is not a Kùzu fork. It is an independent zero-dependency engine written from scratch in Zig around a single-file B+Tree + WAL architecture, built for **low-latency transactional graph + hybrid retrieval** rather than analytical lakehouse scans.

## The architectural difference that matters: OLTP retrieval vs OLAP lakehouse

Kùzu and LadybugDB are **columnar and schema-first** (`CREATE NODE TABLE`, CSR-style compressed adjacency). That design excels when a query scans millions of edges, computes whole-graph aggregations, or joins Parquet files in a data-engineering pipeline.

LatticeDB is **row-oriented, schema-flexible, and transactional**. It is optimized for the queries interactive applications and AI agents actually run while a user or LLM waits: sub-millisecond point lookups, bounded multi-hop neighborhoods, hybrid BM25 + HNSW + Personalized PageRank context assembly, microsecond Copy-on-Write sandbox branching, and high-rate durable commits (`~40 µs` single `fsync` commit; up to `2.09M nodes/s` batched).

| Dimension | LatticeDB | LadybugDB (ex-Kùzu) |
|---|---|---|
| **Storage engine** | Row-oriented B+Tree + WAL in **one `.ltdb` file** | Columnar node/CSR tables |
| **Schema model** | Flexible property graph + optional declared indexes | Strict DDL (`CREATE NODE TABLE` / `CREATE REL TABLE`) |
| **Optimized for** | Point lookups, bounded traversals, GraphRAG, real-time agent writes | Full-graph analytical scans, bulk aggregations, BI pipelines |
| **Vector engine** | Two-tier `VSQ8` hot codes + exact `f32` rescoring (zero recall loss) + `AutoEmbedder` | HNSW vector index |
| **GraphRAG primitives** | One-call `retrieveContext` (BM25 + HNSW + RRF + Forward-Push PPR + token budget) | Separate vector/FTS/Cypher queries |
| **Branching (`fork`/`diff`/`merge`)** | Instant Copy-on-Write in-memory forks + structural diff + ACID merge | None |
| **Durable streams & CDC** | Built-in named streams, consumer offsets & `__lattice_changes` | None |
| **Built-in tooling** | `lattice studio` UI, `lattice mcp` server, Prometheus `/metrics` in one binary | Separate Explorer web container / CLI |
| **Language SDKs** | C, Python, TypeScript, Go, Java, Swift (macOS & iOS XCFramework) | Python, TypeScript, Rust, Go, Java, C++ |
| **Data lakehouse formats** | JSON, JSONL, CSV, RDF (Turtle / N-Triples), raw `.ltdb` byte serialization | Native Arrow, Parquet, DuckDB, Iceberg/S3 |
| **Written in** | Zig (zero external dependencies) | C++ |

## Published performance context

We do not publish cross-machine benchmark ratios against Kùzu or LadybugDB; see [how to read the numbers](./overview.md#how-to-read-the-numbers). A widely cited [Data Quarry embedded graph benchmark](https://thedataquarry.com/blog/embedded-db-2/) measured Kùzu at `19 ms` on a 2-hop query over 100K nodes on its dataset and hardware. On LatticeDB's public C API benchmark (`100K` nodes, `500K` edges, Apple M5), a 2-hop Cypher count takes `9.7 µs` at p50 (`8.0 µs` for `count(DISTINCT c)`), and a 100K-chunk hybrid BM25 + 128-d HNSW + 2-hop query takes `338 µs` ([Benchmarks](../performance/benchmarks.md)). Because the schemas, hardware, and queries differ, benchmark your own workload on both engines if raw throughput decides your choice.

## Where LatticeDB goes further than Kùzu / LadybugDB

- **Agent and GraphRAG substrate in the engine.** One-call `retrieveContext` fuses BM25 + HNSW + Reciprocal Rank Fusion + hub-penalized Local Personalized PageRank + temporal validity into a token-budgeted prompt subgraph without round-tripping intermediate arrays through Python or Node.js.
- **Speculative Copy-on-Write branching.** `db.fork()` creates an isolated writable branch in microseconds without copying unchanged 4 KB pages, with `db.diff()` and atomic `db.mergeFork()` when an agent workflow succeeds.
- **Durable streams and reactive `AutoEmbedder` pipelines.** Mutations flow into an ordered, crash-safe log inside the same `.ltdb` file ([Durable Streams](../guides/durable-streams.md)).
- **True single-file portability + iOS/macOS Swift.** One file to copy, back up online (`lattice backup`), serialize to S3 bytes, or ship inside an iOS/macOS app via `LatticeDBCore.xcframework`, plus `lattice studio` and `lattice mcp` compiled directly into the CLI binary.

## Where LadybugDB is the better choice

- **Analytical graph queries and OLAP aggregations.** If your workload touches a large fraction of the graph on every query, columnar scans and vectorized execution have a structural throughput advantage over a row-oriented store.
- **Lakehouse interoperability.** Native zero-copy Arrow, Parquet, and DuckDB integration makes LadybugDB a natural fit when your graph is one stage in a larger analytics warehouse.
- **Strict tabular schemas and broader Cypher DDL.** If you want enforced column types via `CREATE NODE TABLE` or a minimal port from an existing Kùzu codebase, LadybugDB preserves that exact model.

## Choosing

- Migrating an existing Kùzu analytics pipeline or querying Parquet/DuckDB lakehouse data? Choose **LadybugDB**.
- Building an AI agent, GraphRAG service, desktop/mobile app, or developer tool that needs sub-millisecond neighborhood queries, hybrid BM25 + HNSW + PageRank retrieval, schema-flexible mutations, durable changefeeds, and CoW branching in one file? Choose **LatticeDB** — start with the [Quick Start](../getting-started/quickstart.md).
