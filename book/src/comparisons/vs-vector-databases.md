# LatticeDB vs Vector Databases

Most retrieval systems start with a dedicated vector store — Chroma, LanceDB, Qdrant, pgvector, or `sqlite-vec` — and for a flat corpus of independent chunks, that is often all you need. This page covers what happens as soon as your data has **relationships, exact terms, provenance, temporal validity, or agent state**, and compares LatticeDB's two-tier vector + graph engine against standalone vector stores.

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

| Capability | LatticeDB | Chroma | LanceDB | pgvector | sqlite-vec |
|---|---|---|---|---|---|
| **Deployment** | Embedded single file (or `:memory:`) | Embedded / client-server | Embedded directory / cloud | PostgreSQL server extension | SQLite C extension |
| **Vector index** | Two-tier `VSQ8` hot codes + exact `f32` HNSW (zero recall loss) | HNSW | IVF-PQ / IVF-HNSW | HNSW / IVFFlat | Brute-force scan |
| **Scoped multi-index** | Global + per-`(Label, property)` HNSW + `AutoEmbedder` | Per-collection | Per-column | Per-column | Virtual table |
| **Full-text search** | Native BM25 + phrases + prefix + Levenshtein fuzzy | BM25 / sparse | Native FTS (Tantivy-based) | PostgreSQL `tsvector` | Separate FTS5 virtual table |
| **Graph traversal & PPR** | Native Cypher + `shortestPath` + Forward-Push PPR | None | None | SQL recursive CTEs only | SQL recursive CTEs only |
| **One-call GraphRAG** | Native token-budgeted `retrieveContext` + `rrf()` | None | Rerankers (flat rows) | DIY SQL + app code | DIY SQL + app code |
| **Branching (`fork`/`diff`/`merge`)** | Microsecond Copy-on-Write forks + ACID merge | None | Lance dataset versions | None | File copy only |
| **Durable streams & CDC** | Built-in streams, consumer offsets & `__lattice_changes` | None | None | Logical decoding | None |
| **ACID transactions** | Full WAL-backed ACID across graph, vectors, FTS & streams | Collection-level | Append / versioned commits | Full PostgreSQL ACID | Full SQLite ACID |
| **Built-in UI & MCP** | `lattice studio` + `lattice mcp` + Prometheus `/metrics` | CLI / server | Separate | pgAdmin / ecosystem | Third-party tools |

## Why LatticeDB's two-tier `VSQ8` + `f32` HNSW matters locally

Embedded vector engines usually force an unpleasant trade-off: keep full `f32` vectors in RAM during HNSW traversal (blowing out memory past 100K–1M vectors) or quantize lossily and accept degraded recall.

LatticeDB separates navigation from final ranking:
- **Hot navigation tier (`VSQ8`):** Compact affine 8-bit scalar-quantized codes (~4x smaller RAM working set) drive SIMD distance evaluations during HNSW graph traversal.
- **Cold exact tier (`f32`):** Full-precision vectors live on cold overflow pages and are fetched via analytical branch-and-bound rescoring for top candidates, achieving **zero recall loss** relative to pure `f32` HNSW (`98.3%` recall@10 at 100K vectors in `122 µs`; `95.6%` recall@10 at 1M vectors in `0.21 ms` with a 2 GB cache or `1.34 ms` bounded inside the default 100 MB cache).

And against brute-force embedded vector extensions (`sqlite-vec` / C cosine scan), our head-to-head benchmark on the same Apple M5 ([Competitive Analysis](../performance/competitive-analysis.md#measured-here-latticedb-and-sqlite)) measures **160 µs vs 23.1 ms (144x faster)** for 128-d vector top-10 + 1-hop graph expansion at 100K chunks, and **338 µs vs 25.1 ms (74x faster)** for full BM25 + vector + RRF + 2-hop hybrid retrieval.

## Published third-party latency figures (1M vectors, 10-NN)

The figures below come from each vendor's published documentation or third-party benchmarks on hardware and datasets we did not control. Treat them strictly as order-of-magnitude context — see [how to read the numbers](./overview.md#how-to-read-the-numbers) and full citations in [Competitive Analysis](../performance/competitive-analysis.md#cited-from-others).

| System | Published 10-NN latency at ~1M vectors | Architecture |
|---|---|---|
| FAISS HNSW (single thread) | 0.5–3 ms | In-memory library (no persistence/ACID) |
| Weaviate | 1.4 ms mean, 3.1 ms p99 | Distributed server |
| Qdrant | ~1–2 ms | Distributed server |
| Milvus + SQ8 | 2.2 ms p99 | Distributed server |
| LanceDB | 3–5 ms | Embedded columnar |
| Chroma | 4–5 ms mean | Embedded / server |
| pgvector HNSW | ~5 ms at 99% recall | PostgreSQL server extension |
| Pinecone P2 | ~15 ms (including network) | Managed cloud |
| `sqlite-vec` | ~17 ms (brute-force scan) | Embedded SQLite extension |

*(For reference on LatticeDB's own synthetic 1M-vector benchmark on Apple M5: `0.21 ms` p50 with a 2 GB cache, or `1.34 ms` p50 inside the default 100 MB cache; see [Benchmarks](../performance/benchmarks.md#vector-search).)*

## When a dedicated vector database is still the better choice

- **Your corpus is genuinely flat.** If your documents have no meaningful relationships, lineage, authorship, or entity structure, a pure vector/columnar store like LanceDB is simpler and avoids graph storage overhead.
- **Tens of millions to billions of vectors across a cluster.** LatticeDB is a single-file, single-machine database benchmarked up to 1M vectors (~1 GB file). Distributed sharding and replication belong to Qdrant, Milvus, Weaviate, or Pinecone.
- **You already run PostgreSQL as your central server.** If all of your application state already lives in Postgres over a network, `pgvector` keeps relational metadata and HNSW vectors inside one server transaction.

## When LatticeDB fits best

Choose LatticeDB when your retrieval problem has **structure** — codebases, research libraries, knowledge bases, episodic/semantic agent memory, customer timelines — and you want **vectors, BM25, Cypher traversal, Personalized PageRank, CoW sandbox branching, and durable change streams** unified in a single local file. Start with [Building a RAG System](../guides/rag-system.md) or [Working with Embeddings](../guides/embeddings.md).
