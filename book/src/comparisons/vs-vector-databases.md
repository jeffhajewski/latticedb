# LatticeDB vs Vector Databases

Most retrieval systems start with a dedicated vector store — Qdrant, Weaviate, Milvus, LanceDB, Chroma, pgvector, or `sqlite-vec` — and for a flat corpus of independent chunks, that is often all you need. This page covers what happens as soon as your data has **relationships, exact terms, provenance, temporal validity, or agent state**, and compares LatticeDB's two-tier vector + graph + local embedding engine against state-of-the-art vector databases.

## Where vector-only retrieval hits a wall

A pure vector index answers one question well: *which embedding vectors sit nearest this query vector?* In real applications, three gaps appear almost immediately:

1. **Chunks lose their structural context.** A chunk belongs to a document, authored by a person, linked to a ticket, superseded by a newer revision, or dependent on another symbol in a codebase. Recovering that neighborhood from a flat vector store requires maintaining a second relational or graph database and joining IDs in application memory.
2. **Dense embeddings miss exact lexical tokens.** Identifiers, stack-trace error codes, SKUs, function names, and version numbers require BM25 lexical matching (and typo-tolerant fuzzy search), fused with vector similarity via Reciprocal Rank Fusion (`rrf()`).
3. **Multi-hop relevance is a graph diffusion problem, not a cosine threshold.** Answering *"what context matters most around these seed hits without drowning in high-degree super-hubs?"* calls for hub-penalized **Local Personalized PageRank** (`algo.ppr` / `retrieveContext`), not just top-$k$ cosine neighbors.

The conventional architecture stitches together a vector store + SQLite/Postgres + a background queue + custom Python/TypeScript graph glue. LatticeDB executes the entire pipeline inside **one ACID `.ltdb` file**:

```cypher
MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
WHERE (chunk.embedding <=> $query_vector < 0.3
       OR chunk.text @@ 'connection pool exhausted')
  AND doc.version = $current_version
RETURN doc.title, author.name, chunk.text
ORDER BY chunk.embedding <=> $query_vector
LIMIT 10
```

Or in a single budgeted GraphRAG call (`db.retrieve_context` / `db.retrieveContext` / `CALL db.retrieveContext`) that fuses BM25 + HNSW seeds via RRF, runs Forward-Push Personalized PageRank, induces connecting edges, enforces temporal validity, and packs a token-budgeted prompt. See [Building a RAG System](../guides/rag-system.md).

## Feature comparison

| Capability | LatticeDB | Qdrant / Weaviate / Milvus | LanceDB | Chroma | pgvector | sqlite-vec |
|---|---|---|---|---|---|---|
| **Deployment** | Embedded single file (or `:memory:`) | Networked server / cluster (Qdrant also has local mode) | Embedded directory / cloud | Embedded / client-server | PostgreSQL server extension | SQLite C extension |
| **Vector index** | Two-tier `VSQ8` hot codes + exact `f32` HNSW (zero recall loss) | HNSW / DiskANN / IVF + SQ8 / PQ / BQ | IVF-PQ / IVF-HNSW | HNSW | HNSW / IVFFlat | Brute-force scan |
| **Local embedding engine** | Built-in zero-dep GGUF BERT (Metal GPU + AMX + SIMD) & inline Cypher `embed()` | External service / Python client plugins (`fastembed`) | Python/TS SDK integrations | Python/JS SDK wrappers | External / `pgai` | External in app code |
| **Scoped multi-index** | Global + per-`(Label, property)` HNSW + `AutoEmbedder` | Multi-vector per point / collection | Per-column | Per-collection | Per-column | Virtual table |
| **Full-text search** | Native BM25 + phrases + prefix + Levenshtein fuzzy | Sparse vectors / BM25 | Native FTS (Tantivy-based) | BM25 / sparse | PostgreSQL `tsvector` | Separate FTS5 virtual table |
| **Graph traversal & PPR** | Native Cypher + `shortestPath` + Forward-Push PPR | None (payload filters only) | None | None | SQL recursive CTEs only | SQL recursive CTEs only |
| **One-call GraphRAG** | Native token-budgeted `retrieveContext` + `rrf()` | Hybrid RRF (flat points only) | Rerankers (flat rows) | None | DIY SQL + app code | DIY SQL + app code |
| **Branching (`fork`/`diff`/`merge`)** | Microsecond Copy-on-Write forks + ACID merge | Snapshots only | Lance dataset versions | None | None | File copy only |
| **Durable streams & CDC** | Built-in streams, consumer offsets & `__lattice_changes` | Server/enterprise CDC or webhooks | None | None | Logical decoding | None |
| **ACID transactions** | Full WAL-backed ACID across graph, vectors, FTS & streams | Point/batch eventual or raft-backed | Append / versioned commits | Collection-level | Full PostgreSQL ACID | Full SQLite ACID |
| **Built-in UI & MCP** | `lattice studio` + `lattice mcp` + Prometheus `/metrics` | Web dashboard + Prometheus + external MCP | Separate | CLI / server | pgAdmin / ecosystem | Third-party tools |

## Why LatticeDB's two-tier `VSQ8` + `f32` HNSW matters locally

Embedded vector engines usually force an unpleasant trade-off: keep full `f32` vectors in RAM during HNSW traversal (blowing out memory past 100K–1M vectors) or quantize lossily and accept degraded recall.

LatticeDB separates navigation from final ranking:
- **Hot navigation tier (`VSQ8`):** Compact affine 8-bit scalar-quantized codes (~4x smaller RAM working set) drive SIMD distance evaluations during HNSW graph traversal.
- **Cold exact tier (`f32`):** Full-precision vectors live on cold overflow pages and are fetched via analytical branch-and-bound rescoring for top candidates, achieving **zero recall loss** relative to pure `f32` HNSW (`98.3%` recall@10 at 100K vectors in `122 µs`; `95.6%` recall@10 at 1M vectors in `0.21 ms` with a 2 GB cache or `1.34 ms` bounded inside the default 100 MB cache).

And against brute-force embedded vector extensions (`sqlite-vec` / C cosine scan), our head-to-head benchmark on the same Apple M5 ([Competitive Analysis](../performance/competitive-analysis.md#measured-here-latticedb-and-sqlite)) measures **160 µs vs 23.1 ms (144x faster)** for 128-d vector top-10 + 1-hop graph expansion at 100K chunks, and **338 µs vs 25.1 ms (74x faster)** for full BM25 + vector + RRF + 2-hop hybrid retrieval.

## 1M-vector 10-NN latency comparison

LatticeDB's rows below come from `zig build capi-benchmark -- --suite vector-1m` through `include/lattice.h` on an Apple M5 (1M 128-d cosine vectors, WAL + ACID persistence enabled; see [Benchmarks](../performance/benchmarks.md#vector-search)). The remaining rows come from each vendor's published documentation or third-party benchmarks on hardware and datasets we did not control — treat cross-hardware rows strictly as order-of-magnitude context (see [how to read the numbers](./overview.md#how-to-read-the-numbers) and full citations in [Competitive Analysis](../performance/competitive-analysis.md#cited-from-others)).

| System | 10-NN latency at ~1M vectors | Architecture & notes |
|---|---|---|
| **LatticeDB 0.21 (warm 2 GB cache)** | **`0.21 ms` p50 (`0.46 ms` p99)** | **Embedded single file, two-tier `VSQ8` + exact `f32` HNSW (`95.6%` recall@10, ACID WAL)** |
| **LatticeDB 0.21 (default 100 MB cache)** | **`1.34 ms` p50 (`3.1 ms` p99; `2.0 ms` @ `98.4%` recall)** | **Embedded single file, out-of-core (`185 MB` RSS over `1.07 GB` file)** |
| FAISS HNSW (single thread) | 0.5–3 ms | In-memory library (no persistence, WAL, or ACID) |
| Qdrant | ~1–2 ms | Distributed Rust vector server (in-RAM HNSW / scalar quantization) |
| Weaviate | 1.4 ms mean, 3.1 ms p99 | Distributed Go vector server |
| Milvus + SQ8 | 2.2 ms p99 | Distributed vector server |
| LanceDB | 3–5 ms | Embedded columnar (`IVF-PQ` / `IVF-HNSW` over Lance files) |
| Chroma | 4–5 ms mean | Embedded / client-server |
| pgvector HNSW | ~5 ms at 99% recall | PostgreSQL server extension |
| Pinecone P2 | ~15 ms (including network) | Managed cloud service |
| `sqlite-vec` | ~17 ms (brute-force scan) | Embedded SQLite C extension (no ANN index) |

## When a dedicated vector database is still the better choice

- **Your corpus is genuinely flat.** If your documents have no meaningful relationships, lineage, authorship, or entity structure, a pure vector/columnar store like LanceDB is simpler and avoids graph storage overhead.
- **Tens of millions to billions of vectors across a cluster.** LatticeDB is a single-file, single-machine database benchmarked up to 1M vectors (~1 GB file). Distributed sharding and replication belong to Qdrant, Milvus, Weaviate, or Pinecone.
- **You already run PostgreSQL as your central server.** If all of your application state already lives in Postgres over a network, `pgvector` keeps relational metadata and HNSW vectors inside one server transaction.

## When LatticeDB fits best

Choose LatticeDB when your retrieval problem has **structure** — codebases, research libraries, knowledge bases, episodic/semantic agent memory, customer timelines — and you want **vectors, BM25, Cypher traversal, Personalized PageRank, CoW sandbox branching, and durable change streams** unified in a single local file. Start with [Building a RAG System](../guides/rag-system.md) or [Working with Embeddings](../guides/embeddings.md).
