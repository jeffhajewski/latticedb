---
name: latticedb
description: "Write accurate client code, Cypher queries, GraphRAG retrieval pipelines, and local embedding workflows with LatticeDB (Zig, Python, TypeScript/Node.js, Browser/WASM, Java/Kotlin, .NET/C#, Go, Swift, Rust, and CLI/MCP). Activate whenever a project imports @import(\"lattice\"), latticedb, @hajewski/latticedb, @hajewski/latticedb-wasm, io.latticedb, LatticeDB (.NET or Swift), .ltdb/.lattice files, or asks for an embedded graph + vector + BM25 database."
---

# LatticeDB — Agent Quick Reference & Guardrails

LatticeDB is an **embedded, single-file (`.ltdb` or `:memory:`) ACID database** combining a labeled property graph, zero-copy 16-byte `Span` slices over BLAKE3 content-addressed LZ4 `BLOBS`, two-tier `VSQ8` + exact `f32` HNSW vector search, BM25 + fuzzy/trigram full-text search (with Porter stemming, `snake_case`/`camelCase` sub-tokens, `*infix*` wildcards, and inline `<= 128 B` dictionary postings), Personalized PageRank & CSR GraphRAG analytics (`algo.leiden`, `algo.pageRank`), Copy-on-Write branching (`fork`/`diff`/`merge`), optional `XChaCha20-Poly1305` encrypted-at-rest vaults, and durable event streams in one engine (no daemon, no Docker, single-writer + concurrent multi-thread and cross-process WAL snapshot readers).

## Critical Guardrails: LatticeDB vs Neo4j / SQL (DO vs DON'T)

Do **not** guess Neo4j server DDL, APOC/GDS procedures, or DIY RAG loops. Use LatticeDB's native primitives:

| Mistake (Hallucinated Neo4j / SQL) | Correct LatticeDB Idiom |
|---|---|
| `CREATE INDEX FOR (n:Person) ON (n.name)` (Cypher DDL) | Create indexes via SDK API: `create_node_property_index`, `create_node_fts_index`, `create_node_vector_index` |
| `CALL db.index.vector.queryNodes(...)` or `cosineSimilarity()` | Use `<=>` vector distance operator (smaller = closer): `WHERE n.embedding <=> $vec < 0.35 ORDER BY n.embedding <=> $vec LIMIT 10` |
| External OpenAI/PyTorch setup just for local embeddings | Use built-in zero-dep GGUF engine: `LocalEmbedder("bge-small")` or inline Cypher `WHERE n.embedding <=> embed($q) < 0.35` |
| `CALL db.index.fulltext.queryNodes(...)` | Declare FTS index on `(Label, prop)` first (`preset="code"` / `trigrams=True` for unseparated code substrings), then `WHERE n.text @@ "phrase OR prefix* OR *infix* -excluded"` |
| `CALL gds.pageRank.stream(...)` / `gds.louvain.*` / `apoc.*` | Use built-in zero-setup CSR procedures: `CALL algo.pageRank()`, `CALL algo.leiden()`, `CALL algo.louvain()`, `CALL algo.wcc()`, `CALL algo.degree()`, `CALL algo.ppr()`, `CALL algo.shortestPath()` |
| `elementId(n)` | Use `id(n)` (returns 64-bit integer node/edge ID) |
| `'a' \|\| 'b'` or `len(s)` / `char_length(s)` | Use `'a' + 'b'` for string/list concatenation and `size(x)` for string/list length (`length(p)` is path hop count) |
| `datetime()` / Neo4j temporal types | Store Unix millisecond `i64` timestamps (`valid_from` / `valid_to`), assert facts via `assert_temporal_edge`, and query point-in-time with `MATCH (a)-[r]->(b) AS OF $ts_ms` |
| Looping `create_node` 10,000 times | Use single-call `batch_insert_nodes` / `batchInsertNodes` & `batch_insert_edges` / `batchInsertEdges` (~2.09M nodes/s) |
| Hand-rolling BM25 + vector RRF + BFS in application code | Call `retrieve_context` / `retrieveContext` (one-call BM25 + HNSW + RRF + Forward-Push Personalized PageRank + pre-filtering + token budget) |
| Duplicate entity nodes (`"Postgre-SQL"` vs `"PostgreSQL"`) | Call `resolve_entity` / `resolveEntity` (4-tier folded exact -> `aliases` -> Levenshtein fuzzy -> HNSW semantic) or `upsert_node_by_key` for deterministic keys |
| Inlining 10–100 KB source files, tool logs, or repeated prompts directly inside node strings | Store immutable, BLAKE3-deduplicated `BLOBS` via `txn.put_blob` / `blob($src)` + zero-copy `Span.slice` / `subspan(f.content, $off, $len)` and hydrate lazily via `text(n.body)` or `db.read_span_text(span)` |

## Package Coordinates & Offline Reference Commands

- **Zig (`0.16.0+`, zero-FFI native module):** `zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz` (`@import("lattice")`)
- **Python (`3.9+`):** `pip install latticedb` (`uvx latticedb docs python`)
- **TypeScript / Node (`18+`):** `npm install @hajewski/latticedb` (`npx @hajewski/latticedb docs typescript`)
- **Browser / Edge WASM:** `npm install @hajewski/latticedb-wasm` (2.1 MB `wasm32-wasi` + SIMD128 with Memory, IndexedDB & OPFS persistence)
- **Java / Kotlin (`JDK 17+`):** Maven/Gradle `org.latticedb:latticedb:0.25.0` (bundles Linux/macOS/Windows x64+arm64 JNI)
- **.NET (`net8.0+`, C# & F#):** `dotnet add package LatticeDB` (bundles Linux/macOS/Windows x64+arm64 native RID libraries)
- **Swift (`Swift 6`, macOS 13+ / iOS 16+):** `.package(url: "https://github.com/jeffhajewski/latticedb-swift.git", from: "0.25.0")`
- **Go (`cgo`):** `go get github.com/jeffhajewski/latticedb/bindings/go@v0.25.0`
- **Rust (`edition 2021`, zero external deps):** `latticedb = "0.25.0"` (`bindings/rust`, links `liblattice` for CLI/Tauri/desktop apps)
- **CLI / MCP / Studio / Snapshots / Blobs:** `lattice docs [cypher|zig|python|typescript|java|go|swift|dotnet]`, `lattice mcp --memory --watch . --embed-model=bge-small --studio`, `lattice mcp --memory --watch . --print-config claude`, `lattice snapshot manifest|diff|apply|inspect`, `lattice blobs gc app.ltdb`, `lattice query app.ltdb --read-only`

## Reference Files in This Skill

Load the specific reference matching the user's language or task:

- [references/cypher.md](references/cypher.md) — Complete LatticeDB Cypher syntax, `<=>`, `@@`, `embed()`, `rerank()`, `rrf()`, `MATCH ... AS OF`, and `CALL` procedures
- [references/zig.md](references/zig.md) — Native Zig 0.16+ package (`build.zig.zon`, `@import("lattice")`) signatures and complete recipes
- [references/python.md](references/python.md) — Python SDK (`latticedb`) signatures and complete recipes
- [references/typescript.md](references/typescript.md) — TypeScript / Node.js SDK (`@hajewski/latticedb`) signatures and complete recipes
- [references/java.md](references/java.md) — Java 17+ SDK (`org.latticedb:latticedb`) signatures and complete recipes
- [references/go.md](references/go.md) — Go SDK (`github.com/jeffhajewski/latticedb/bindings/go`) signatures and complete recipes
- [references/swift.md](references/swift.md) — Swift 6 SDK (`latticedb-swift`) signatures and complete recipes
- [references/dotnet.md](references/dotnet.md) — .NET 8+ / C# SDK (`LatticeDB`) signatures and complete recipes
