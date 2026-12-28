# LatticeDB vs Neo4j

Neo4j is the reference enterprise property-graph database and the reason most developers know Cypher. LatticeDB speaks a rich subset of Cypher over the same labeled-property-graph model, but it runs **as an embedded single-file library inside your application process** rather than as a networked JVM database server.

If you are choosing between LatticeDB and Neo4j, the first question is architectural: **do you want a shared multi-client database cluster, or a zero-ops local graph engine that lives inside your app or agent?**

## Server versus embedded

Neo4j runs as a standalone service. Clients open Bolt connections over TCP, serialize parameters, wait on network + IPC round-trips, and manage credentials, memory heaps, backups, and container deployments. In return, many microservices and users can read and write the same central graph concurrently, and the cluster can scale across machines. (Neo4j's embedded mode is JVM-only, so Python, TypeScript, Go, Swift, Rust, and C applications must run the server.)

LatticeDB links directly into your process (`pip install latticedb`, `npm install @hajewski/latticedb`, Maven/Gradle `org.latticedb:latticedb`, Go module, Swift XCFramework, or C). There is no daemon, no socket, no serialization boundary for internal traversal hops, and no configuration file. A query executes directly against 4 KB pages cached in your process, and an entire database is one `.ltdb` file you can copy, fork in memory, or store per user/agent/project.

## What you give up by choosing LatticeDB

Being direct about the boundary saves painful rewrites later (see [When to Use LatticeDB](../getting-started/when-to-use.md)):

- **Multi-client networked writes.** One OS process owns a `.ltdb` file at a time (with parallel multi-core readers and a single serialized writer inside that process). When ten microservices need concurrent write access over a network, use Neo4j or PostgreSQL.
- **Horizontal clustering and multi-machine scale.** LatticeDB is a single-file, single-host engine. Sharding, distributed consensus, and multi-datacenter read replicas are out of scope by design.
- **Complete Cypher + APOC surface.** LatticeDB implements `MATCH`, `OPTIONAL MATCH`, `WHERE`, `MERGE`, `UNWIND`, `WITH`, `UNION`, `CASE`, `FOREACH`, `CALL { }` subqueries, comprehensions, `shortestPath`, `EXPLAIN`, `PROFILE`, and built-in procedures (`db.retrieveContext`, `algo.ppr`, `algo.shortestPath`, `db.metrics`). Quantified path patterns, `LOAD CSV`, custom user-defined procedures/APOC, temporal/spatial types, and RBAC admin DDL are Neo4j territory.
- **Fifteen-plus years of enterprise ecosystem.** Neo4j Bloom, Aura managed cloud, enterprise RBAC/auditing, and a massive body of production operational experience.

## What you gain by choosing LatticeDB

- **Zero operational footprint and per-tenant isolation.** Give every AI agent, desktop user, mobile device, repository, or CI test its own `.ltdb` file (or `:memory:` instance). No Docker container, no JVM heap tuning, and no cloud bill per idle database.
- **Microsecond in-process latency.** Third-party server benchmarks typically place networked Neo4j lookups in the single-digit to tens of milliseconds once Bolt + network overhead is included; an in-process LatticeDB indexed Cypher lookup takes **2.5 µs** (`0.24 µs` via C API property read), a 2-hop count over 100K nodes takes **9.7 µs**, and a 100K-chunk hybrid BM25 + 128-d HNSW + 2-hop query takes **338 µs** ([Benchmarks](../performance/benchmarks.md)). Most of that gap is eliminating the network and client-server serialization — which is the entire point of embedding.
- **Copy-on-Write branching (`fork` / `diff` / `mergeFork`).** Clone a writable in-memory branch of a live database in microseconds with zero page copying, let an agent test a multi-step plan, inspect the JSON/typed graph diff, and atomically merge or discard it — a workflow that is prohibitively heavy on a client-server graph cluster.
- **AI-native retrieval & durable streams built into the core.** Two-tier `VSQ8` + exact `f32` HNSW vectors, BM25 + fuzzy text search, Reciprocal Rank Fusion (`rrf()`), Forward-Push Personalized PageRank, token-budgeted `retrieveContext`, and WAL-backed event streams + changefeeds ship in the core MIT-licensed engine (no separate GDS plugin or Enterprise CDC tier).
- **Embedded Studio, MCP, and Prometheus metrics in one binary.** Run `lattice studio app.ltdb` for an interactive visual graph workbench, Context Lab, and slow-query flight recorder, or `lattice mcp app.ltdb` to expose the graph directly to MCP-compatible AI assistants.

## Side by side

| Dimension | LatticeDB | Neo4j |
|---|---|---|
| **Deployment** | Embedded library, single `.ltdb` file or `:memory:` | Client-server daemon / cloud (JVM-only embedded) |
| **Native SDKs** | C, Python, TypeScript/Node, Go, Java 17+, Swift (macOS & iOS) | Bolt drivers for all languages; embedded is JVM-only |
| **Cypher** | Core query/mutation subset + `EXPLAIN`/`PROFILE` + GraphRAG procedures | Full Cypher + APOC + Graph Data Science |
| **Concurrency** | Single process: parallel multi-core readers + 1 writer | Multi-process, multi-client concurrent writers |
| **Clustering** | No (single-file + continuous backup / S3 byte snapshots) | Yes (Causal Clustering / Aura) |
| **Vector search** | Two-tier `VSQ8` + exact `f32` HNSW + `AutoEmbedder` | Native HNSW vector index |
| **Full-text search** | Native BM25 + fuzzy Levenshtein | Lucene-backed full-text index |
| **GraphRAG & PageRank** | Built-in `retrieveContext` + local Forward-Push PPR | External orchestration + GDS plugin |
| **CoW `fork` / `diff` / `merge`** | Native microsecond branching | None |
| **Durable streams & CDC** | Built-in streams & `__lattice_changes` (MIT) | Change Data Capture (Enterprise / Aura) |
| **Visualisation & observability** | Built-in `lattice studio`, Prometheus `/metrics`, slow-query ring buffer | Neo4j Browser, Bloom, Ops Manager, Prometheus |
| **AI agent integration** | Built-in `lattice mcp` stdio server | External MCP server + running Neo4j instance |
| **License** | MIT | GPLv3 (Community) / Commercial (Enterprise) |

## Choosing

- Choose **Neo4j** when multiple backend services read and write one shared organizational graph over the network, when your dataset exceeds a single machine, or when you rely on full Cypher / APOC / enterprise RBAC.
- Choose **LatticeDB** when the graph belongs to an agent, local service, CLI, desktop/iOS app, or per-tenant sandbox — and not operating a JVM database server is a feature rather than a compromise.
- **Using both together** is also a strong pattern: Neo4j as the shared cloud system of record, exporting or syncing working subgraphs into embedded LatticeDB files on edge nodes, developer laptops, or agent sandboxes for microsecond offline retrieval and speculative branching.
