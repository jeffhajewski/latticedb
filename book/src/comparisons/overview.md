# Choosing an Embedded Graph Database

Embedded databases run inside your application process instead of behind a network socket. This section compares LatticeDB with the databases teams most often evaluate alongside it — both single-purpose embedded engines and client-server graph databases — and explains where each alternative is the stronger choice.

If you are deciding whether LatticeDB fits your problem at all, start with [When to Use LatticeDB](../getting-started/when-to-use.md) — it is candid about where a different tool is the better answer.

## Why teams pick LatticeDB: collapsing the local retrieval stack

Modern AI agents, GraphRAG pipelines, and local-first knowledge tools rarely ask only one kind of question. A single turn typically needs:

1. **Exact lexical matching** (BM25) for identifiers, error codes, names, and phrases.
2. **Semantic similarity** (HNSW vector search) for paraphrases and conceptual recall.
3. **Graph structure and ranking** (multi-hop traversal and Personalized PageRank) for provenance, authorship, dependencies, and temporal validity.
4. **Transactional eventing and sandboxing** (changefeeds, consumer offsets, and speculative branching) so background embedders and agent tool runs stay consistent.

Without LatticeDB, teams usually stitch together **SQLite** (metadata) + **Chroma or LanceDB** (vectors) + **a local queue or polling table** (events) + **in-memory application code** (graph walks and RRF/PageRank), keeping three stores synchronized across crashes. LatticeDB puts all four inside **one portable `.ltdb` file** behind **one ACID write-ahead log**.

## The landscape

| Capability | LatticeDB | SQLite (+ FTS5 / sqlite-vec) | LadybugDB (ex-Kùzu) | LanceDB / Chroma | Neo4j |
|---|---|---|---|---|---|
| **Deployment** | Embedded, single file | Embedded, single file | Embedded directory/file | Embedded directory (or server) | Server (JVM-only embedded) |
| **Data model** | Property graph | Relational tables | Property graph | Vectors + tabular metadata | Property graph |
| **Query language** | Cypher (`EXPLAIN` / `PROFILE`) | SQL | Cypher | SDK / SQL filter expressions | Full Cypher + APOC |
| **Graph traversal** | Native (`O(V + E)` BFS reachability, `shortestPath`) | Joins & recursive CTEs | Native columnar joins | None | Native |
| **Vector search** | Two-tier `VSQ8` + exact `f32` HNSW (global & per-label/prop) | Brute-force C extension (`sqlite-vec`) | Native HNSW | IVF-PQ / HNSW | Native HNSW |
| **Full-text search** | Native BM25 + fuzzy Levenshtein | FTS5 extension (BM25) | Native BM25 | Native FTS / sparse | Lucene index |
| **GraphRAG & PageRank** | Built-in `retrieveContext`, `rrf()`, Forward-Push PPR | DIY in application code | DIY / external | Vector + FTS reranking only | GDS library (server) |
| **Branching (`fork`/`diff`/`merge`)** | Microsecond Copy-on-Write in-memory forks + ACID merge | File copy only | None | Dataset versioning (Lance) | None |
| **Durable streams & CDC** | Built-in named streams, consumer offsets & changefeed | Triggers / polling tables | None | None | Enterprise CDC |
| **Concurrency** | In-process parallel readers (`RwLock`) + 1 writer | Multi-process readers + 1 writer | In-process readers + 1 writer | Multi-reader / append-oriented | Multi-client server |
| **Built-in UI, MCP & Metrics** | `lattice studio`, `lattice mcp`, Prometheus `/metrics` | Third-party CLIs & GUIs | Explorer UI (separate) | Cloud / separate UI | Browser, Bloom, Ops Manager |
| **Language SDKs** | C, Python, TypeScript, Go, Java, Swift (macOS/iOS) | Every language | Python, TS, Rust, Go, Java, C++ | Python, TS, Rust | Drivers for every language |
| **Storage shape** | Row-oriented OLTP & low-latency retrieval | Row-oriented OLTP | Columnar OLAP / lakehouse | Columnar / Lance fragments | Row-oriented OLTP |

## Detailed comparisons

- [LatticeDB vs SQLite](./vs-sqlite.md) — our closest philosophical relative, and the comparison measured head to head on the same machine across writes, joins, recursive CTEs, FTS5, and hybrid vector+graph retrieval
- [LatticeDB vs Kùzu and LadybugDB](./vs-kuzu.md) — transactional row-oriented graph retrieval versus columnar analytical graph lakehouses
- [LatticeDB vs Neo4j](./vs-neo4j.md) — zero-server in-process embedding and CoW branching versus multi-client clustered graph infrastructure
- [LatticeDB vs vector databases](./vs-vector-databases.md) — Chroma, LanceDB, pgvector, and `sqlite-vec` when retrieval outgrows flat chunks

## How to read the numbers

Benchmark comparisons in this documentation separate two very different categories of evidence:

- **Head-to-head measurements (`zig build capi-benchmark`).** LatticeDB and SQLite run on the same machine, over the exact same generated data and RNG seeds, each through its own public C API with matching durability (`WAL` enabled and `fsync` on every commit, `100 MB` page cache). Both OLTP/traversal (`--suite core --suite sqlite`) and hybrid BM25 + 128-d vector + graph workloads (`--suite hybrid`) are reproducible from source. Full methodology and spreads live in [Competitive Analysis](../performance/competitive-analysis.md#measured-here-latticedb-and-sqlite).
- **Published third-party figures.** Numbers for Kùzu, Neo4j, Weaviate, Qdrant, Milvus, LanceDB, Chroma, pgvector, and `sqlite-vec` at 1M scale come from vendor documentation or independent benchmarks on hardware and datasets we did not control. Treat them as order-of-magnitude orientation only, never as direct head-to-head ratios.

## Decision guide by workload

- Choose **LatticeDB** when relationships, vector similarity, and lexical search all participate in the same question — such as agent memory, GraphRAG, code/document intelligence, or desktop/mobile knowledge graphs — and you want one embedded file with ACID transactions, durable change streams, instant CoW sandboxes, and built-in Studio/MCP tooling.
- Choose **SQLite** when your data is fundamentally tabular, when you need multi-process concurrent file access, or when thirty-year ubiquity and ecosystem breadth matter more than native HNSW or graph algorithms.
- Choose **LadybugDB** when your graph workload is analytical — full-graph aggregations, columnar scans, and zero-copy Arrow / Parquet / DuckDB pipelines.
- Choose **Neo4j** when multiple networked services share a write-heavy graph, when you need full Cypher + APOC compatibility, or when your dataset outgrows a single machine.
- Choose a **dedicated vector database** (LanceDB, Qdrant, Milvus, pgvector) when your corpus is flat chunks with no meaningful graph relationships, or when you need distributed sharding across tens of millions to billions of vectors.
