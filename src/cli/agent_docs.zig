//! Agent- and LLM-optimized reference guides compiled into the LatticeDB CLI & MCP server.
//!
//! Powers:
//! - `lattice docs [overview|cypher|zig|python|typescript|java|go|swift|dotnet|all|list]`
//! - `lattice docs install-skill [target_dir]`
//! - `lattice mcp` resources (`lattice://docs/<topic>`) and `client-sdk-guide` prompt

const std = @import("std");
const compat = @import("compat");

pub const Topic = enum {
    overview,
    cypher,
    zig,
    python,
    typescript,
    java,
    go,
    swift,
    dotnet,

    pub const all = [_]Topic{
        .overview,
        .cypher,
        .zig,
        .python,
        .typescript,
        .java,
        .go,
        .swift,
        .dotnet,
    };

    pub const reference_topics = [_]Topic{
        .cypher,
        .zig,
        .python,
        .typescript,
        .java,
        .go,
        .swift,
        .dotnet,
    };

    pub fn slug(self: Topic) []const u8 {
        return switch (self) {
            .overview => "overview",
            .cypher => "cypher",
            .zig => "zig",
            .python => "python",
            .typescript => "typescript",
            .java => "java",
            .go => "go",
            .swift => "swift",
            .dotnet => "dotnet",
        };
    }

    pub fn title(self: Topic) []const u8 {
        return switch (self) {
            .overview => "LatticeDB Agent Quick Reference & Neo4j Diff Guardrails",
            .cypher => "LatticeDB Cypher Dialect, Operators & Procedures",
            .zig => "LatticeDB Native Zig 0.16+ Package Reference (@import(\"lattice\"))",
            .python => "LatticeDB Python SDK Reference (latticedb)",
            .typescript => "LatticeDB TypeScript / Node.js SDK Reference (@hajewski/latticedb)",
            .java => "LatticeDB Java 17+ SDK Reference (org.latticedb:latticedb)",
            .go => "LatticeDB Go SDK Reference (bindings/go)",
            .swift => "LatticeDB Swift 6 SDK Reference (latticedb-swift)",
            .dotnet => "LatticeDB .NET 8+ / C# SDK Reference (LatticeDB)",
        };
    }

    pub fn summary(self: Topic) []const u8 {
        return switch (self) {
            .overview => "Architecture mental model, top Neo4j/SQL anti-hallucination guardrails (DO vs DON'T), and SDK routing.",
            .cypher => "Supported clauses, <=> vector distance, @@ BM25 search, embed()/rerank()/rrf(), MATCH ... AS OF, and CALL procedures.",
            .zig => "Zig package manager setup (zig fetch / build.zig.zon), zero-FFI @import(\"lattice\"), Database, Spans/BLOBS, trigram FTS, and fork/mergeFork.",
            .python => "Exact Python imports, transactions, batch_insert_nodes, resolve_entity, LocalEmbedder, retrieve_context, and LatticeChatMemory.",
            .typescript => "Exact TypeScript async/await signatures, LocalEmbedder, retrieveContext, createVercelAiTools, and fork/mergeFork.",
            .java => "Maven/Gradle setup (Java 17+), try-with-resources transactions, NodeSpec/EdgeSpec, LocalEmbedder, retrieveContext, and LatticeChatMemory.",
            .go => "Go cgo client setup, db.Update transactions, BatchInsertNodes, ResolveEntity, Native embeddings, and NewChatMemory.",
            .swift => "SwiftPM setup (macOS 13+ / iOS 16+), Sendable APIs, PropertyValue.vector, LocalEmbedder, retrieveContext, and LatticeChatMemory.",
            .dotnet => "NuGet setup (.NET 8+ / C#), IDisposable Database/Transaction, NodeSpec/EdgeSpec, EncryptedVfs, RetrieveContext, and SnapshotDiff.",
        };
    }

    pub fn mcpUri(self: Topic) []const u8 {
        return switch (self) {
            .overview => "lattice://docs/overview",
            .cypher => "lattice://docs/cypher",
            .zig => "lattice://docs/zig",
            .python => "lattice://docs/python",
            .typescript => "lattice://docs/typescript",
            .java => "lattice://docs/java",
            .go => "lattice://docs/go",
            .swift => "lattice://docs/swift",
            .dotnet => "lattice://docs/dotnet",
        };
    }

    pub fn fromString(raw: []const u8) ?Topic {
        const s = std.mem.trim(u8, raw, " \t\r\n");
        if (s.len == 0) return .overview;
        if (std.ascii.eqlIgnoreCase(s, "overview") or
            std.ascii.eqlIgnoreCase(s, "index") or
            std.ascii.eqlIgnoreCase(s, "quickstart") or
            std.ascii.eqlIgnoreCase(s, "guardrails")) return .overview;
        if (std.ascii.eqlIgnoreCase(s, "cypher") or
            std.ascii.eqlIgnoreCase(s, "query")) return .cypher;
        if (std.ascii.eqlIgnoreCase(s, "zig") or
            std.ascii.eqlIgnoreCase(s, "zon") or
            std.ascii.eqlIgnoreCase(s, "ziglang")) return .zig;
        if (std.ascii.eqlIgnoreCase(s, "python") or
            std.ascii.eqlIgnoreCase(s, "py")) return .python;
        if (std.ascii.eqlIgnoreCase(s, "typescript") or
            std.ascii.eqlIgnoreCase(s, "ts") or
            std.ascii.eqlIgnoreCase(s, "node") or
            std.ascii.eqlIgnoreCase(s, "nodejs") or
            std.ascii.eqlIgnoreCase(s, "js") or
            std.ascii.eqlIgnoreCase(s, "javascript")) return .typescript;
        if (std.ascii.eqlIgnoreCase(s, "java") or
            std.ascii.eqlIgnoreCase(s, "jvm") or
            std.ascii.eqlIgnoreCase(s, "kotlin") or
            std.ascii.eqlIgnoreCase(s, "maven") or
            std.ascii.eqlIgnoreCase(s, "gradle")) return .java;
        if (std.ascii.eqlIgnoreCase(s, "go") or
            std.ascii.eqlIgnoreCase(s, "golang")) return .go;
        if (std.ascii.eqlIgnoreCase(s, "swift") or
            std.ascii.eqlIgnoreCase(s, "ios") or
            std.ascii.eqlIgnoreCase(s, "macos") or
            std.ascii.eqlIgnoreCase(s, "spm")) return .swift;
        if (std.ascii.eqlIgnoreCase(s, "dotnet") or
            std.ascii.eqlIgnoreCase(s, ".net") or
            std.ascii.eqlIgnoreCase(s, "net") or
            std.ascii.eqlIgnoreCase(s, "csharp") or
            std.ascii.eqlIgnoreCase(s, "c#") or
            std.ascii.eqlIgnoreCase(s, "cs") or
            std.ascii.eqlIgnoreCase(s, "nuget")) return .dotnet;
        return null;
    }

    pub fn fromMcpUri(uri: []const u8) ?Topic {
        const prefix = "lattice://docs/";
        if (!std.mem.startsWith(u8, uri, prefix)) return null;
        return fromString(uri[prefix.len..]);
    }

    pub fn markdown(self: Topic) []const u8 {
        return switch (self) {
            .overview => OVERVIEW_MD,
            .cypher => CYPHER_MD,
            .zig => ZIG_MD,
            .python => PYTHON_MD,
            .typescript => TYPESCRIPT_MD,
            .java => JAVA_MD,
            .go => GO_MD,
            .swift => SWIFT_MD,
            .dotnet => DOTNET_MD,
        };
    }
};

/// Installs `SKILL.md` and `references/{cypher,python,typescript,java,go,swift,dotnet}.md` into `target_dir`.
pub fn installSkill(target_dir: []const u8) !void {
    try compat.fs.cwd().makePath(target_dir);

    var path_buf: [4096]u8 = undefined;
    const refs_dir = try std.fmt.bufPrint(&path_buf, "{s}/references", .{target_dir});
    try compat.fs.cwd().makePath(refs_dir);

    {
        const skill_path = try std.fmt.bufPrint(&path_buf, "{s}/SKILL.md", .{target_dir});
        const f = try compat.fs.cwd().createFile(skill_path, .{ .truncate = true });
        defer f.close();
        try f.pwriteAll(SKILL_MD, 0);
    }

    for (Topic.reference_topics) |topic| {
        const ref_path = try std.fmt.bufPrint(&path_buf, "{s}/references/{s}.md", .{ target_dir, topic.slug() });
        const f = try compat.fs.cwd().createFile(ref_path, .{ .truncate = true });
        defer f.close();
        try f.pwriteAll(topic.markdown(), 0);
    }
}

pub const SKILL_HEADER =
    \\---
    \\name: latticedb
    \\description: "Write accurate client code, Cypher queries, GraphRAG retrieval pipelines, and local embedding workflows with LatticeDB (Zig, Python, TypeScript/Node.js, Browser/WASM, Java/Kotlin, .NET/C#, Go, Swift, Rust, and CLI/MCP). Activate whenever a project imports @import(\"lattice\"), latticedb, @hajewski/latticedb, @hajewski/latticedb-wasm, io.latticedb, LatticeDB (.NET or Swift), .ltdb/.lattice files, or asks for an embedded graph + vector + BM25 database."
    \\---
    \\
    \\
;

pub const OVERVIEW_MD =
    \\# LatticeDB — Agent Quick Reference & Guardrails
    \\
    \\LatticeDB is an **embedded, single-file (`.ltdb` or `:memory:`) ACID database** combining a labeled property graph, zero-copy 16-byte `Span` slices over BLAKE3 content-addressed LZ4 `BLOBS`, two-tier `VSQ8` + exact `f32` HNSW vector search, BM25 + fuzzy/trigram full-text search (with Porter stemming, `snake_case`/`camelCase` sub-tokens, `*infix*` wildcards, and inline `<= 128 B` dictionary postings), Personalized PageRank & CSR GraphRAG analytics (`algo.leiden`, `algo.pageRank`), Copy-on-Write branching (`fork`/`diff`/`merge`), optional `XChaCha20-Poly1305` encrypted-at-rest vaults, and durable event streams in one engine (no daemon, no Docker, single-writer + concurrent multi-thread and cross-process WAL snapshot readers).
    \\
    \\## Critical Guardrails: LatticeDB vs Neo4j / SQL (DO vs DON'T)
    \\
    \\Do **not** guess Neo4j server DDL, APOC/GDS procedures, or DIY RAG loops. Use LatticeDB's native primitives:
    \\
    \\| Mistake (Hallucinated Neo4j / SQL) | Correct LatticeDB Idiom |
    \\|---|---|
    \\| `CREATE INDEX FOR (n:Person) ON (n.name)` (Cypher DDL) | Create indexes via SDK API: `create_node_property_index`, `create_node_fts_index`, `create_node_vector_index` |
    \\| `CALL db.index.vector.queryNodes(...)` or `cosineSimilarity()` | Use `<=>` vector distance operator (smaller = closer): `WHERE n.embedding <=> $vec < 0.35 ORDER BY n.embedding <=> $vec LIMIT 10` |
    \\| External OpenAI/PyTorch setup just for local embeddings | Use built-in zero-dep GGUF engine: `LocalEmbedder("bge-small")` or inline Cypher `WHERE n.embedding <=> embed($q) < 0.35` |
    \\| `CALL db.index.fulltext.queryNodes(...)` | Declare FTS index on `(Label, prop)` first (`preset="code"` / `trigrams=True` for unseparated code substrings), then `WHERE n.text @@ "phrase OR prefix* OR *infix* -excluded"` |
    \\| `CALL gds.pageRank.stream(...)` / `gds.louvain.*` / `apoc.*` | Use built-in zero-setup CSR procedures: `CALL algo.pageRank()`, `CALL algo.leiden()`, `CALL algo.louvain()`, `CALL algo.wcc()`, `CALL algo.degree()`, `CALL algo.ppr()`, `CALL algo.shortestPath()` |
    \\| `elementId(n)` | Use `id(n)` (returns 64-bit integer node/edge ID) |
    \\| `'a' \|\| 'b'` or `len(s)` / `char_length(s)` | Use `'a' + 'b'` for string/list concatenation and `size(x)` for string/list length (`length(p)` is path hop count) |
    \\| `datetime()` / Neo4j temporal types | Store Unix millisecond `i64` timestamps (`valid_from` / `valid_to`), assert facts via `assert_temporal_edge`, and query point-in-time with `MATCH (a)-[r]->(b) AS OF $ts_ms` |
    \\| Looping `create_node` 10,000 times | Use single-call `batch_insert_nodes` / `batchInsertNodes` & `batch_insert_edges` / `batchInsertEdges` (~2.09M nodes/s) |
    \\| Hand-rolling BM25 + vector RRF + BFS in application code | Call `retrieve_context` / `retrieveContext` (one-call BM25 + HNSW + RRF + Forward-Push Personalized PageRank + pre-filtering + token budget) |
    \\| Duplicate entity nodes (`"Postgre-SQL"` vs `"PostgreSQL"`) | Call `resolve_entity` / `resolveEntity` (4-tier folded exact -> `aliases` -> Levenshtein fuzzy -> HNSW semantic) or `upsert_node_by_key` for deterministic keys |
    \\| Inlining 10–100 KB source files, tool logs, or repeated prompts directly inside node strings | Store immutable, BLAKE3-deduplicated `BLOBS` via `txn.put_blob` / `blob($src)` + zero-copy `Span.slice` / `subspan(f.content, $off, $len)` and hydrate lazily via `text(n.body)` or `db.read_span_text(span)` |
    \\
    \\## Package Coordinates & Offline Reference Commands
    \\
    \\- **Zig (`0.16.0+`, zero-FFI native module):** `zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz` (`@import("lattice")`)
    \\- **Python (`3.9+`):** `pip install latticedb` (`uvx latticedb docs python`)
    \\- **TypeScript / Node (`18+`):** `npm install @hajewski/latticedb` (`npx @hajewski/latticedb docs typescript`)
    \\- **Browser / Edge WASM:** `npm install @hajewski/latticedb-wasm` (2.1 MB `wasm32-wasi` + SIMD128 with Memory, IndexedDB & OPFS persistence)
    \\- **Java / Kotlin (`JDK 17+`):** Maven/Gradle `org.latticedb:latticedb:0.25.0` (bundles Linux/macOS/Windows x64+arm64 JNI)
    \\- **.NET (`net8.0+`, C# & F#):** `dotnet add package LatticeDB` (bundles Linux/macOS/Windows x64+arm64 native RID libraries)
    \\- **Swift (`Swift 6`, macOS 13+ / iOS 16+):** `.package(url: "https://github.com/jeffhajewski/latticedb-swift.git", from: "0.25.0")`
    \\- **Go (`cgo`):** `go get github.com/jeffhajewski/latticedb/bindings/go@v0.25.0`
    \\- **Rust (`edition 2021`, zero external deps):** `latticedb = "0.25.0"` (`bindings/rust`, links `liblattice` for CLI/Tauri/desktop apps)
    \\- **CLI / MCP / Studio / Snapshots / Blobs:** `lattice docs [cypher|zig|python|typescript|java|go|swift|dotnet]`, `lattice mcp --memory --watch . --embed-model=bge-small --studio`, `lattice mcp --memory --watch . --print-config claude`, `lattice snapshot manifest|diff|apply|inspect`, `lattice blobs gc app.ltdb`, `lattice query app.ltdb --read-only`
    \\
;

pub const SKILL_MD = SKILL_HEADER ++ OVERVIEW_MD ++
    \\
    \\## Reference Files in This Skill
    \\
    \\Load the specific reference matching the user's language or task:
    \\
    \\- [references/cypher.md](references/cypher.md) — Complete LatticeDB Cypher syntax, `<=>`, `@@`, `embed()`, `rerank()`, `rrf()`, `MATCH ... AS OF`, and `CALL` procedures
    \\- [references/zig.md](references/zig.md) — Native Zig 0.16+ package (`build.zig.zon`, `@import("lattice")`) signatures and complete recipes
    \\- [references/python.md](references/python.md) — Python SDK (`latticedb`) signatures and complete recipes
    \\- [references/typescript.md](references/typescript.md) — TypeScript / Node.js SDK (`@hajewski/latticedb`) signatures and complete recipes
    \\- [references/java.md](references/java.md) — Java 17+ SDK (`org.latticedb:latticedb`) signatures and complete recipes
    \\- [references/go.md](references/go.md) — Go SDK (`github.com/jeffhajewski/latticedb/bindings/go`) signatures and complete recipes
    \\- [references/swift.md](references/swift.md) — Swift 6 SDK (`latticedb-swift`) signatures and complete recipes
    \\- [references/dotnet.md](references/dotnet.md) — .NET 8+ / C# SDK (`LatticeDB`) signatures and complete recipes
    \\
;

pub const CYPHER_MD =
    \\# LatticeDB Cypher Reference
    \\
    \\## Supported Clauses
    \\- Reading: `MATCH`, `OPTIONAL MATCH`, `MATCH ... AS OF <ms_or_iso8601>`, `WHERE`, `WITH`, `UNWIND`, `RETURN [DISTINCT]`, `ORDER BY ... [ASC|DESC] [NULLS FIRST|LAST]`, `SKIP`, `LIMIT`, `UNION [ALL]`, `CALL { ... }`
    \\- Writing: `CREATE`, `MERGE ... [ON CREATE SET ...] [ON MATCH SET ...]`, `SET n.k = v`, `SET n += $map`, `SET n:Label`, `REMOVE n.k`, `REMOVE n:Label`, `DELETE`, `DETACH DELETE`, `FOREACH (x IN list | ...)`
    \\- Diagnostics: Prefix any query with `EXPLAIN` (physical plan without mutating) or `PROFILE` (executes and returns `operator`, `details`, `rows`, `elapsed_us`).
    \\- Note: A mutation query without `RETURN` returns 0 columns and 0 rows. Add `RETURN` when you need created IDs or properties back.
    \\
    \\## LatticeDB Search & Temporal Extensions
    \\
    \\```cypher
    \\// 1. Vector similarity (<=> returns distance: smaller = more similar)
    \\MATCH (c:Chunk)-[:PART_OF]->(d:Document)
    \\WHERE c.embedding <=> $query_vec < 0.35
    \\RETURN d.title, c.text, c.embedding <=> $query_vec AS dist
    \\ORDER BY dist ASC LIMIT 10
    \\
    \\// 2. Inline native GGUF embedding + cross-encoder reranking (no external ML service)
    \\MATCH (c:Chunk)
    \\WHERE c.embedding <=> embed($question, 'bge-small') < 0.45
    \\WITH c LIMIT 25
    \\RETURN c.text, rerank($question, c.text, 'ms-marco-minilm') AS score
    \\ORDER BY score DESC LIMIT 5
    \\
    \\// 3. BM25 full-text search (requires declared FTS index on (Chunk, text))
    \\// Supports: Porter stemming, snake_case/camelCase sub-tokens, "exact phrases", OR, -exclusions, prefix*, *infix*, fuzzy~
    \\MATCH (c:Chunk)
    \\WHERE c.text @@ '"write-ahead log" OR recovery* OR *chaseord* -deprecated'
    \\RETURN id(c) AS id, c.text LIMIT 10
    \\
    \\// 4. Temporal point-in-time query over [valid_from, valid_to) intervals
    \\MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF $timestamp_ms
    \\RETURN c.name
    \\
    \\// 5. Zero-copy 16-byte Spans over BLAKE3-deduplicated LZ4 BLOBS (hydrated only on text()/bytes())
    \\CREATE (f:File {path: $path, content: blob($source)})
    \\WITH f
    \\CREATE (f)-[:DEFINES]->(:Symbol {qname: $qname, body: subspan(f.content, $offset, $length)});
    \\
    \\MATCH (c:Symbol)-[:CALLS]->(s:Symbol {qname: $qname})
    \\WHERE c.body @@ 'checkpoint'
    \\RETURN c.qname, byte_size(c.body) AS bytes, text(c.body) AS code
    \\ORDER BY c.qname LIMIT 20
    \\```
    \\
    \\## Built-in `CALL` Procedures
    \\
    \\| Procedure | Yielded Columns | Notes |
    \\|---|---|---|
    \\| `CALL db.labels()` | `label` | Active node labels |
    \\| `CALL db.relationshipTypes()` | `relationshipType` | Active edge types |
    \\| `CALL db.propertyKeys()` | `propertyKey` | Known property keys |
    \\| `CALL db.indexes()` | `type`, `entityType`, `labelOrType`, `property`, `encoding` | Declared property, fulltext, and HNSW vector indexes |
    \\| `CALL db.metrics()` | `name`, `category`, `value` | Storage, cache, WAL, and latency telemetry |
    \\| `CALL algo.ppr(seeds[, opts])` | `node`, `nodeId`, `score`, `hop`, `isSeed` | Forward-Push Local Personalized PageRank (`{damping, epsilon, maxHops, maxResults, penalizeHubs}`) |
    \\| `CALL algo.shortestPath(src, dst[, opts])` | `step`, `node`, `nodeId`, `edge`, `edgeId`, `relationshipType` | Unweighted BFS shortest path (`{maxHops, direction, relationshipType}`) |
    \\| `CALL algo.pageRank([opts])` | `node`, `nodeId`, `score` | Sub-10ms CSR global PageRank (`{damping, iterations, tolerance, label, relationshipType}`) |
    \\| `CALL algo.leiden([opts])` | `node`, `nodeId`, `communityId`, `modularity` | Leiden community detection with connectivity refinement (`{resolution, maxPasses, label, relationshipType}`) |
    \\| `CALL algo.hierarchy.refresh([opts])` | `levelsBuilt`, `communitiesCreated`, `communitiesUpdated`, `communitiesUnchanged`, `communitiesRemoved`, `modularity` | Materialize/incrementally refresh multi-level `:Community` hierarchy for Global GraphRAG (`{levels, baseResolution, resolutionScale, label, relationshipType, incremental, summaryMaxEntities}`) |
    \\| `CALL algo.hierarchy.dirty([opts])` | `node`, `nodeId`, `communityKey`, `level`, `memberCount`, `summary` | List `:Community` nodes needing custom LLM summarization (`{level}`) |
    \\| `CALL algo.louvain([opts])` | `node`, `nodeId`, `communityId`, `modularity` | Multi-level Louvain modularity community detection (`{resolution, maxPasses, label, relationshipType}`) |
    \\| `CALL algo.wcc([opts])` | `node`, `nodeId`, `componentId` | Weakly Connected Components (`{label, relationshipType}`) |
    \\| `CALL algo.degree([opts])` | `node`, `nodeId`, `inDegree`, `outDegree`, `degree` | In/out/total degree centrality (`{label, relationshipType}`) |
    \\| `CALL db.retrieveContext(query[, opts])` | `rank`, `node`, `nodeId`, `score`, `hop`, `isSeed`, `renderedText`, `estimatedTokens` | One-call BM25 + HNSW + RRF + Local PPR GraphRAG (`{maxHops, maxNodes, maxTokens, useLocalEmbed, embedModel, useLocalRerank, rerankModel, asOfMs, windowStartMs, windowEndMs, windowStrict, filterProperty, filterValue}`) |
    \\
    \\`YIELD node` and `YIELD edge` bind real graph entities (`node.title`, `labels(node)`, `id(node)` work downstream).
    \\
    \\## Key Built-in Functions
    \\- Entities & paths: `id(n)`, `labels(n)`, `type(r)`, `properties(x)`, `keys(x)`, `startNode(r)`, `endNode(r)`, `nodes(p)`, `relationships(p)`, `length(p)`
    \\- Zero-copy Spans & BLOBS: `blob(str_or_bytes)`, `subspan(span, offset, length)`, `byte_size(span)`, `text(span)`, `bytes(span)` (hydrate lazily; FTS `@@` indexes `Span` properties natively)
    \\- Embedding & fusion: `embed(text[, model])`, `hashEmbed(text[, dims])`, `rerank(query, doc[, model])`, `rrf(rank1, rank2, ...)`
    \\- Strings & lists: `toLower(s)`, `toUpper(s)`, `trim(s)`, `substring(s, start[, len])`, `split(s, delim)`, `replace(s, find, repl)`, `size(x)`, `head(list)`, `last(list)`, `tail(list)`, `range(a, b[, step])`
    \\- Math & types: `coalesce(a, b, ...)`, `toInteger(x)`, `toFloat(x)`, `toString(x)`, `toBoolean(x)`, `abs(x)`, `ceil(x)`, `floor(x)`, `round(x)`, `sqrt(x)`, `sign(x)`
    \\- Aggregations: `count(x)`, `count(*)`, `sum(x)`, `avg(x)`, `min(x)`, `max(x)`, `collect(x)`
    \\
    \\## Unsupported in Cypher (Do Not Generate)
    \\- Schema/admin DDL: `CREATE INDEX`, `DROP INDEX`, `CREATE CONSTRAINT`, `SHOW INDEXES`, `USE`, `GRANT` (create/drop indexes via SDK methods; inspect via `CALL db.indexes()`).
    \\- `LOAD CSV` (use `lattice import` or SDK `batch_insert_nodes`), `apoc.*`, `gds.*`, `elementId()` (use `id()`), `datetime()`/`date()`/`point()`, `'a' || 'b'` (use `+`), quantified path patterns `((a)-->(b)){1,3}` (use `-[:R*1..3]->`).
    \\
;

pub const PYTHON_MD =
    \\# LatticeDB Python SDK Reference (`latticedb`)
    \\
    \\- **Install:** `pip install latticedb` (Python 3.9+, bundles `liblattice` + CLI on Linux/macOS/Windows x64+arm64).
    \\- **Core imports:**
    \\  ```python
    \\  from latticedb import (
    \\      Database, AutoEmbedder, ChangefeedWorker, AgentMemoryToolkit,
    \\      LatticeChatMemory, LatticeLangChainRetriever, LatticeLlamaIndexRetriever,
    \\      SnapshotSession, sync_snapshot, LatticeError, LatticeQueryError,
    \\  )
    \\  from latticedb.embedding import (
    \\      LocalEmbedder, hash_embed, native_embed, native_embed_batch, native_embed_info, native_rerank,
    \\  )
    \\  ```
    \\- **Gotchas:**
    \\  1. `LocalEmbedder` is imported from `latticedb.embedding`, not `latticedb`.
    \\  2. `txn.batch_insert_nodes` and `txn.batch_insert_edges` take plain Python dicts (`{"labels": [...], "properties": {...}}` and `{"source": src, "target": dst, "type": "REL"}`), not wrapper classes.
    \\  3. Always call `txn.commit()` at the end of a `with db.write() as txn:` block (exiting without `txn.commit()` rolls back).
    \\
    \\## Core API Contract
    \\
    \\| Task | Exact Python Call | Notes |
    \\|---|---|---|
    \\| Open file / memory | `with Database("app.ltdb", create=True) as db:` or `Database(":memory:")` | Pass `read_only=True` for concurrent cross-process WAL snapshot readers; `encryption_key="..."` (or `LATTICE_ENCRYPTION_KEY`) for XChaCha20-Poly1305 encrypted vaults |
    \\| Declare indexes | `db.create_node_property_index("Entity", "name")`<br>`db.create_node_fts_index("Chunk", "text")`<br>`db.create_node_fts_index("Symbol", "name", preset="code")`<br>`db.create_node_vector_index("Chunk", "vec", dimensions=384)` | Idempotent schema setup (`preset="code"` / `trigrams=True` adds 3-byte substring trigrams on top of default Porter stemming + `snake_case`/`camelCase` sub-tokens) |
    \\| Write transaction | `with db.write() as txn: ... txn.commit()` | Rolls back automatically on exception or exit if `commit()` is not reached |
    \\| Bulk insert | `ids = txn.batch_insert_nodes([{"labels": ["Chunk"], "properties": {"text": "..."}}])`<br>`eids = txn.batch_insert_edges([{"source": src, "target": dst, "type": "PART_OF"}])` | Single FFI round-trip (~2.09M nodes/s); prefer over loops of `create_node` |
    \\| Keyed upsert & vector probe | `u = txn.upsert_node_by_key("Entity", "slug", "pg", {"title": "Postgres"})`<br>`has = txn.has_vector(u.node_id)` | O(1) create-or-update (requires declared `(Label, key)` property index) & zero-copy vector check |
    \\| Temporal & provenance | `txn.assert_temporal_edge(src, dst, "WORKS_AT", valid_from_ms=t_ms)`<br>`txn.forget_closure([msg_id], mode="tombstone")` | SQL:2011 `[valid_from, valid_to)` supersession & transitive provenance DAG cascade purge |
    \\| Entity resolution | `res = txn.resolve_entity("Entity", "Postgre-SQL")` | 4-tier exact/folded -> `aliases` -> fuzzy -> vector; returns `res.node_id`, `res.created`, `res.match_kind` |
    \\| Cypher query | `rows = db.query("MATCH (n:Chunk) WHERE n.id = $id RETURN n.text AS t", parameters={"id": 1})` | Auto-picks read vs write txn; `for row in rows:` yields `dict[str, Any]` |
    \\| Local GGUF embed | `embedder = LocalEmbedder(model="bge-small")`<br>`auto = db.auto_embed("Chunk", ["title", "text"], embedder=embedder)`<br>`auto.sync_once()` | Uses built-in Apple Accelerate AMX / Metal GPU / SIMD engine (384-d `bge-small`) |
    \\| GraphRAG context & hierarchy | `db.refresh_hierarchy(levels=2)` -> `db.set_community_summary(cid, "...")`<br>`ctx = db.retrieve_context(query="...", use_local_embed=True, embed_model="bge-small", max_hops=2, max_tokens=1500)` | Fuses Global `:Community` themes + BM25 + HNSW + RRF + Local PPR; supports `filter_property`/`filter_value` & `window_start_ms`/`window_end_ms` |
    \\| Framework adapters | `from latticedb.integrations import LatticeLangChainRetriever, LatticeChatMessageHistory, create_langchain_tools, LatticeLlamaIndexRetriever, LatticePropertyGraphReader` | Zero-mandatory-dep LangChain/LangGraph & LlamaIndex adapters |
    \\| Snapshot deltas | `m = db.snapshot_manifest()` -> `d = db.snapshot_diff(m)` -> `Database.snapshot_apply_bytes(d, base_bytes)` | Zero-knowledge `LSM1`/`LSD1` incremental page deltas (plaintext & `LENC` vaults) |
    \\| Index directory | `stats = db.index_directory("./docs", embed_model="bge-small", use_local_embed=True)` | Indexes Markdown (`[[WikiLinks]]`, headings) + code (11 languages) incrementally |
    \\| Chat memory | `chat = LatticeChatMemory(db, session_id="s1")`<br>`chat.add_user_message("...", entities=["LatticeDB"])`<br>`chat.recall("...")` | Supports `chat.get_messages(as_of_ms=...)` and `chat.to_openai_messages()` |
    \\| CoW fork & merge | `fork = db.fork()` -> `delta = fork.diff(db)` -> `stats = db.merge_fork(fork)` | Instant zero-copy in-memory sandbox; `fork.close()` when done |
    \\
    \\## Canonical End-to-End Recipe
    \\
    \\```python
    \\from latticedb import Database, LatticeChatMemory
    \\from latticedb.embedding import LocalEmbedder
    \\
    \\with Database("knowledge.ltdb", create=True) as db:
    \\    db.create_node_fts_index("Note", "body")
    \\    db.create_node_property_index("Entity", "name")
    \\    db.create_node_fts_index("Entity", "name")
    \\
    \\    embedder = LocalEmbedder(model="bge-small")
    \\    auto = db.auto_embed("Note", ["title", "body"], embedder=embedder)
    \\
    \\    with db.write() as txn:
    \\        note_ids = txn.batch_insert_nodes([
    \\            {"labels": ["Note"], "properties": {"title": "WAL Recovery", "body": "Redo pass replays committed frames.", "importance": 2.0}},
    \\            {"labels": ["Note"], "properties": {"title": "Copy-on-Write Fork", "body": "Instant in-memory branching with merge_fork.", "importance": 1.5}},
    \\        ])
    \\        entity = txn.resolve_entity("Entity", "LatticeDB")
    \\        txn.batch_insert_edges([
    \\            {"source": note_ids[0], "target": note_ids[1], "type": "RELATES_TO"},
    \\            {"source": note_ids[0], "target": entity.node_id, "type": "ABOUT"},
    \\        ])
    \\        txn.commit()
    \\
    \\    auto.sync_once()
    \\
    \\    ctx = db.retrieve_context(
    \\        query="how does crash recovery replay frames?",
    \\        use_local_embed=True,
    \\        embed_model="bge-small",
    \\        use_local_rerank=True,
    \\        max_hops=2,
    \\        max_tokens=1500,
    \\        importance_property="importance",
    \\        importance_weight=0.5,
    \\    )
    \\    print(ctx.text)
    \\```
    \\
;

pub const TYPESCRIPT_MD =
    \\# LatticeDB TypeScript / Node.js SDK Reference (`@hajewski/latticedb`)
    \\
    \\- **Install:** `npm install @hajewski/latticedb` (Node.js 18+, bundles `liblattice` + `latticedb` CLI across Linux/macOS/Windows x64+arm64).
    \\- **Core imports:**
    \\  ```typescript
    \\  import { Database, ChangefeedWorker, createAgentMemoryToolkit, SnapshotSession, syncSnapshot } from "@hajewski/latticedb";
    \\  import { LocalEmbedder, hashEmbed, nativeEmbed, nativeEmbedBatch, nativeEmbedInfo, nativeRerank } from "@hajewski/latticedb/embedding";
    \\  import { LatticeChatMemory, LatticeRetriever, createVercelAiTools } from "@hajewski/latticedb/integrations";
    \\  ```
    \\- **Gotchas:**
    \\  1. Almost all `Database` and `Transaction` methods are **`async`** (`await db.open()`, `await db.write(async (txn) => { ... })`, `await db.query(...)`, `await db.close()`). `db.write(...)` auto-commits on resolve and rolls back on throw.
    \\  2. Node and edge IDs in TypeScript are **`bigint`** (e.g. `1n`), while Cypher query integers up to `Number.MAX_SAFE_INTEGER` decode as `number`.
    \\  3. `db.autoEmbed({ label, sourceProperty, embedder })` and `txn.resolveEntity({ label, name })` each take a single options object.
    \\
    \\## Core API Contract
    \\
    \\| Task | Exact TypeScript Call | Notes |
    \\|---|---|---|
    \\| Open & close | `const db = new Database("app.ltdb", { create: true }); await db.open(); ... await db.close();` | Pass `readOnly: true` for cross-process WAL snapshot readers; `encryptionKey: "..."` for AEAD encrypted vaults |
    \\| Declare indexes | `await db.createNodePropertyIndex("Entity", "name");`<br>`await db.createNodeFtsIndex("Note", "body");`<br>`await db.createNodeFtsIndex("Symbol", "name", { preset: "code" });`<br>`await db.createNodeVectorIndex("Note", "embedding", 384);` | Declare via SDK (`{ preset: "code" }` / `{ trigrams: true }` enables unseparated substring trigrams), never Cypher `CREATE INDEX` |
    \\| Write & batch | `await db.write(async (txn) => { const ids = await txn.batchInsertNodes([{ labels: ["Note"], properties: { body: "..." } }]); await txn.batchInsertEdges([{ sourceId: ids[0]!, targetId: ids[1]!, type: "RELATES_TO" }]); });` | Single FFI round-trip (`ids` are `bigint[]`) |
    \\| Keyed upsert & vector probe | `const u = await txn.upsertNodeByKey("Entity", "slug", "pg", { title: "Postgres" });`<br>`const has = await txn.hasVector(u.nodeId);` | O(1) create-or-update (requires declared `(Label, key)` property index) & zero-copy vector check |
    \\| Temporal & provenance | `await txn.assertTemporalEdge({ sourceId, targetId, edgeType: "WORKS_AT", validFromMs });`<br>`await txn.forgetClosure([msgId], { mode: "tombstone" });` | SQL:2011 `[valid_from, valid_to)` supersession & transitive provenance DAG cascade purge |
    \\| Entity resolution | `const ent = await txn.resolveEntity({ label: "Entity", name: "Postgre-SQL" });` | Returns `{ found, created, nodeId, matchKind, confidence }` |
    \\| Cypher query | `const res = await db.query("MATCH (n:Note) WHERE n.id = $id RETURN n.body AS b", { id: 1 });` | Rows are in `res.rows` (`Record<string, PropertyValue>[]`) |
    \\| Local GGUF embed | `const embedder = new LocalEmbedder({ model: "bge-small" });`<br>`const auto = await db.autoEmbed({ label: "Note", sourceProperty: ["title", "body"], embedder });`<br>`await auto.syncOnce();` | Uses built-in Apple AMX / Metal / SIMD GGUF engine |
    \\| GraphRAG context & hierarchy | `await db.refreshHierarchy({ levels: 2 }); await db.setCommunitySummary(cid, "...");`<br>`const ctx = await db.retrieveContext({ query: "...", useLocalEmbed: true, embedModel: "bge-small", maxHops: 2, maxTokens: 1500 });` | Returns `{ text, nodes, edges, estimatedTokens, truncated }`; blends Global `:Community` themes + Local PPR |
    \\| Snapshot deltas | `const m = await db.snapshotManifest(); const d = await db.snapshotDiff(m); Database.snapshotApplyBytes(d, baseBytes);` | Zero-knowledge `LSM1`/`LSD1` incremental page deltas |
    \\| Index directory | `const stats = await db.indexDirectory("./docs", { embedModel: "bge-small", useLocalEmbed: true });` | Incremental Markdown + 11-language code graph indexer |
    \\| Chat & Vercel AI | `const chat = new LatticeChatMemory(db, { sessionId: "s1" });`<br>`const tools = createVercelAiTools(db);` | Drop-in tools for Vercel AI SDK `generateText` / `streamText` |
    \\| CoW fork & merge | `const fork = await db.fork(); const diff = await fork.diff(db); await db.mergeFork(fork); await fork.close();` | Instant Copy-on-Write sandbox |
    \\
    \\## Canonical End-to-End Recipe
    \\
    \\```typescript
    \\import { Database } from "@hajewski/latticedb";
    \\import { LocalEmbedder } from "@hajewski/latticedb/embedding";
    \\
    \\const db = new Database("knowledge.ltdb", { create: true });
    \\await db.open();
    \\try {
    \\  await db.createNodeFtsIndex("Note", "body");
    \\  await db.createNodePropertyIndex("Entity", "name");
    \\  await db.createNodeFtsIndex("Entity", "name");
    \\
    \\  const embedder = new LocalEmbedder({ model: "bge-small" });
    \\  const auto = await db.autoEmbed({ label: "Note", sourceProperty: ["title", "body"], embedder });
    \\
    \\  await db.write(async (txn) => {
    \\    const ids = await txn.batchInsertNodes([
    \\      { labels: ["Note"], properties: { title: "Personalized PageRank", body: "Spreading activation over graph neighbors." } },
    \\      { labels: ["Note"], properties: { title: "CoW Forking", body: "Instant in-memory sandboxes with mergeFork." } },
    \\    ]);
    \\    const canonical = await txn.resolveEntity({ label: "Entity", name: "LatticeDB" });
    \\    await txn.batchInsertEdges([
    \\      { sourceId: ids[0]!, targetId: ids[1]!, type: "RELATES_TO" },
    \\      { sourceId: ids[0]!, targetId: canonical.nodeId, type: "ABOUT" },
    \\    ]);
    \\  });
    \\
    \\  await auto.syncOnce();
    \\
    \\  const ctx = await db.retrieveContext({
    \\    query: "how does spreading activation rank neighbors?",
    \\    useLocalEmbed: true,
    \\    embedModel: "bge-small",
    \\    maxHops: 2,
    \\    maxTokens: 1500,
    \\  });
    \\  console.log(ctx.text);
    \\} finally {
    \\  await db.close();
    \\}
    \\```
    \\
;

pub const JAVA_MD =
    \\# LatticeDB Java 17+ SDK Reference (`org.latticedb:latticedb`)
    \\
    \\- **Install (Maven Central, JDK 17+, zero native setup — bundles Linux/macOS/Windows x64+arm64 JNI):**
    \\  - Maven: `<groupId>org.latticedb</groupId><artifactId>latticedb</artifactId><version>0.25.0</version>`
    \\  - Gradle: `implementation("org.latticedb:latticedb:0.25.0")`
    \\- **Package:** `import io.latticedb.*;` *(Maven groupId is `org.latticedb`, Java package is `io.latticedb` — do not write `import org.latticedb.*`)*
    \\- **Gotchas:**
    \\  1. `Database`, `Transaction`, `AutoEmbedder`, and `Embedding.Client` implement `AutoCloseable` — always wrap in `try (...)`.
    \\  2. `db.write(tx -> { ... return result; })` takes a `TransactionFunction<T>` (return `null` when void); it auto-commits on return and rolls back on exception.
    \\  3. `ContextOptions` uses `new ContextOptions().query("...")` (builder methods on `new ContextOptions()`, **not** `ContextOptions.defaults().queryText(...)`).
    \\  4. `db.query(cypher, params)` always takes two arguments (`Map.of()` when there are no parameters).
    \\
    \\## Core API Contract
    \\
    \\| Task | Exact Java Call | Notes |
    \\|---|---|---|
    \\| Open file / memory | `try (Database db = Database.open("app.ltdb", OpenOptions.defaults().create(true)))` | Also accepts `Path`, `":memory:"`, or `.encryptionKey("...")` |
    \\| Declare indexes | `db.createNodePropertyIndex("Entity", "name");`<br>`db.createNodeFtsIndex("Note", "body");`<br>`db.createNodeFtsIndex("Symbol", "qname", FtsIndexOptions.code());`<br>`db.createNodeVectorIndex("Note", "vec", 384, VectorIndexOptions.defaults());` | Declare via `Database` (`FtsIndexOptions.code()` enables 3-byte code trigrams), never Cypher DDL |
    \\| Bulk insert & upsert | `List<Long> ids = tx.batchInsertNodes(List.of(NodeSpec.of("Note", Map.of("body", "..."))));`<br>`tx.batchInsertEdges(List.of(EdgeSpec.of(ids.get(0), ids.get(1), "RELATES_TO")));`<br>`UpsertNodeResult up = tx.upsertNodeByKey("Entity", "name", "Alice", Map.of("role", "Lead"));` | Single JNI round-trip; `tx.hasVector(nodeId)` probes vector in O(1) |
    \\| Temporal & provenance | `tx.assertTemporalEdge(TemporalEdgeOptions.of(a, b, "WORKS_AT", 1000L));`<br>`tx.forgetClosure(List.of(docId), ForgetClosureOptions.defaults().mode(ForgetMode.TOMBSTONE));` | SQL:2011 `valid_to` supersession & provenance invalidation |
    \\| Entity resolution | `ResolveEntityResult ent = tx.resolveEntity("Entity", "Postgre-SQL");` | `ent.nodeId()`, `ent.created()`, `ent.matchKind()` |
    \\| Cypher & filtered search | `QueryResult res = db.query("MATCH (n:Note) WHERE n.id = $id RETURN n.body AS b", Map.of("id", 1L));`<br>`db.vectorSearchFiltered(null, null, qVec, 10, 64, "tenant", "acme");`<br>`db.ftsSearchFiltered("Note", "body", "graph", 10, "tenant", "acme");` | `res.rows()` is `List<Map<String, Object>>`; `float[]` binds as vector |
    \\| Local GGUF embed | `var embedder = new Embedding.LocalEmbedder("bge-small");`<br>`try (AutoEmbedder auto = db.autoEmbedLocal("Note", "body", embedder).build()) { auto.backfill(); }` | Static helpers: `Embedding.localEmbed`, `localEmbedBatch`, `localRerank` |
    \\| GraphRAG & hierarchy | `db.refreshHierarchy(HierarchyOptions.defaults().levels(2)); db.setCommunitySummary(cid, "...");`<br>`ContextResult ctx = db.retrieveContext(new ContextOptions().query("...").embedModel("bge-small").filter("tenant", "acme").maxHops(2).maxTokens(1500));` | Blends Global `:Community` themes + Local PPR; also `db.snapshotManifest()`, `db.snapshotDiff(m)` |
    \\| Index directory | `IndexStats st = db.indexDirectory(Path.of("./docs"), IndexOptions.defaults().embedModel("bge-small").useLocalEmbed(true));` | Incremental repo & Markdown graph indexer |
    \\| Chat memory | `var chat = new LatticeChatMemory(db, "s1"); chat.addUserMessage("...", List.of("LatticeDB"), null); chat.recall("...");` | `chat.messages(limit, asOfMs)` runs `MATCH ... AS OF` |
    \\| CoW fork & CLI | `try (Database fork = db.fork()) { ... db.mergeFork(fork); }` / `LatticeCLI.run("info", "app.ltdb");` | Instant in-memory branch & embedded CLI |
    \\
    \\## Canonical End-to-End Recipe
    \\
    \\```java
    \\import io.latticedb.*;
    \\import java.util.List;
    \\import java.util.Map;
    \\
    \\Embedding.LocalEmbedder embedder = new Embedding.LocalEmbedder("bge-small");
    \\
    \\try (Database db = Database.open("knowledge.ltdb", OpenOptions.defaults().create(true));
    \\     AutoEmbedder auto = db.autoEmbedLocal("Note", "body", embedder).build()) {
    \\
    \\    db.createNodeFtsIndex("Note", "body");
    \\    db.createNodePropertyIndex("Entity", "name");
    \\    db.createNodeFtsIndex("Entity", "name");
    \\
    \\    db.write(tx -> {
    \\        List<Long> ids = tx.batchInsertNodes(List.of(
    \\                NodeSpec.of("Note", Map.of("title", "Personalized PageRank", "body", "Spreading activation over graph neighbors.")),
    \\                NodeSpec.of("Note", Map.of("title", "CoW Forking", "body", "Instant in-memory sandboxes with mergeFork."))));
    \\        ResolveEntityResult canonical = tx.resolveEntity("Entity", "LatticeDB");
    \\        tx.batchInsertEdges(List.of(
    \\                EdgeSpec.of(ids.get(0), ids.get(1), "RELATES_TO"),
    \\                EdgeSpec.of(ids.get(0), canonical.nodeId(), "ABOUT")));
    \\        return null;
    \\    });
    \\
    \\    auto.backfill();
    \\
    \\    ContextResult ctx = db.retrieveContext(new ContextOptions()
    \\            .query("how does spreading activation rank neighbors?")
    \\            .embedModel("bge-small")
    \\            .maxHops(2)
    \\            .maxTokens(1500));
    \\    System.out.println(ctx.text());
    \\}
    \\```
    \\
;

pub const GO_MD =
    \\# LatticeDB Go SDK Reference (`github.com/jeffhajewski/latticedb/bindings/go`)
    \\
    \\- **Install:** `go get github.com/jeffhajewski/latticedb/bindings/go@v0.25.0` (uses `cgo` + `pkg-config` against installed `liblattice`, or `-tags repolocal` in a repo checkout).
    \\- **Imports:**
    \\  ```go
    \\  import (
    \\      latticedb "github.com/jeffhajewski/latticedb/bindings/go"
    \\      latticeembedding "github.com/jeffhajewski/latticedb/bindings/go/embedding"
    \\  )
    \\  ```
    \\- **Gotchas:**
    \\  1. Pass integer properties as `int64(...)` (not untyped `int` when explicit typing matters, since LatticeDB stores signed 64-bit integers).
    \\  2. `OpenOptions.DisableWAL` and `OpenOptions.DisableLock` are opt-out booleans (WAL and file locking are enabled by default).
    \\
    \\## Core API Contract
    \\
    \\| Task | Exact Go Call | Notes |
    \\|---|---|---|
    \\| Open & close | `db, err := latticedb.Open("app.ltdb", latticedb.OpenOptions{Create: true})`<br>`defer db.Close()` | Pass `":memory:"` or `EncryptionKey: "..."` |
    \\| Declare indexes | `db.CreateNodePropertyIndex("Entity", "name")`<br>`db.CreateNodeFTSIndex("Note", "body")`<br>`db.CreateNodeFTSIndex("Symbol", "qname", latticedb.CodeFTSIndexOptions())`<br>`db.CreateNodeVectorIndex("Note", "embedding", 384, latticedb.VectorIndexOptions{})` | Declare via `db` (`CodeFTSIndexOptions()` enables 3-byte code trigrams), never Cypher DDL |
    \\| Transactions | `err := db.Update(func(tx *latticedb.Tx) error { ... })` / `db.View(func(tx *latticedb.Tx) error { ... })` | Commits on `nil` error, rolls back on non-nil error |
    \\| Bulk insert & upsert | `ids, err := tx.BatchInsertNodes([]latticedb.CreateNodeOptions{{Labels: []string{"Note"}, Properties: map[string]latticedb.Value{"body": "..."}}})`<br>`eids, err := tx.BatchInsertEdges([]latticedb.BatchEdgeSpec{{SourceID: ids[0], TargetID: ids[1], Type: "RELATES_TO"}})`<br>`up, err := tx.UpsertNodeByKey("Entity", "name", "Alice", props)` | Single cgo round-trip; `tx.HasVector(id, "")` probes vector in O(1) |
    \\| Temporal & provenance | `tx.AssertTemporalEdge(latticedb.TemporalEdgeOptions{SourceID: a, TargetID: b, Type: "WORKS_AT", ValidFromMS: 1000})`<br>`tx.ForgetClosure([]latticedb.NodeID{docID}, latticedb.ForgetClosureOptions{})` | SQL:2011 `valid_to` supersession & provenance invalidation |
    \\| Entity resolution | `res, err := tx.ResolveEntity(latticedb.ResolveEntityOptions{Label: "Entity", Name: "Postgre-SQL"})` | Returns `ResolveEntityResult` (`NodeID`, `Created`, `MatchKind`) |
    \\| Cypher & filtered search | `res, err := db.Query("MATCH (n:Note) WHERE n.k = $k RETURN n.body AS b", map[string]latticedb.Value{"k": "v"})`<br>`db.VectorSearchFiltered("", "", qVec, 10, 64, "tenant", "acme")`<br>`db.FTSSearchFiltered("Note", "body", "graph", 10, "tenant", "acme")` | `res.Rows` is `[]map[string]latticedb.Value` (`nil` when no params) |
    \\| Local GGUF embed | `vec, err := latticeembedding.Native("text", "bge-small")`<br>`scores, err := latticeembedding.NativeRerank("query", docs, "ms-marco-minilm")` | Also `db.AutoEmbed(latticedb.AutoEmbedderOptions{...})` |
    \\| GraphRAG & hierarchy | `db.RefreshHierarchy(&latticedb.HierarchyOptions{Levels: 2}); db.SetCommunitySummary(cid, "...")`<br>`ctx, err := db.RetrieveContext(latticedb.ContextOptions{Query: "...", UseLocalEmbed: true, EmbedModel: "bge-small", MaxHops: 2, MaxTokens: 1500})` | Blends Global `:Community` themes + Local PPR; also `db.SnapshotManifest()`, `db.SnapshotDiff(m)` |
    \\| Index & Chat | `stats, err := db.IndexDirectory("./docs", latticedb.IndexOptions{EmbedModel: "bge-small", UseLocalEmbed: true})`<br>`chat, err := latticedb.NewChatMemory(db, latticedb.ChatMemoryOptions{SessionID: "s1"})` | `chat.AddUserMessage`, `chat.Messages(limit)`, `chat.MessagesAsOf(asOfMS, limit)`, `chat.Recall` |
    \\| CoW fork & CLI | `fork, err := db.Fork()` -> `stats, err := db.MergeFork(fork)` / `latticedb.RunCLI("--version")` | Instant Copy-on-Write sandbox |
    \\
;

pub const SWIFT_MD =
    \\# LatticeDB Swift 6 SDK Reference (`latticedb-swift`)
    \\
    \\- **Install (SwiftPM, macOS 13+ & iOS 16+, downloads prebuilt universal `LatticeDBCore.xcframework`):**
    \\  ```swift
    \\  .package(url: "https://github.com/jeffhajewski/latticedb-swift.git", from: "0.25.0")
    \\  // Target dependency: .product(name: "LatticeDB", package: "latticedb-swift")
    \\  ```
    \\- **Gotchas:**
    \\  1. `PropertyValue` conforms to string/int/float/bool/array/dictionary literals, **except** `[Float]` vectors in query `parameters` MUST be wrapped as `.vector(floatArray)` (a bare `[1.0, 2.0]` literal becomes `.list`, not `.vector`).
    \\  2. Call `defer { try? db.close() }` (or close explicitly) when opening file-backed databases in short-lived scopes so WAL state flushes deterministically.
    \\
    \\## Core API Contract
    \\
    \\| Task | Exact Swift Call | Notes |
    \\|---|---|---|
    \\| Open file / memory | `let db = try Database.open(path: "app.ltdb", options: OpenOptions(create: true))` or `try Database.inMemory()` | Pass `encryptionKey: "..."` for `XChaCha20-Poly1305` vaults |
    \\| Declare indexes | `try db.createNodePropertyIndex(label: "Entity", property: "name")`<br>`try db.createNodeFTSIndex(label: "Note", property: "body")`<br>`try db.createNodeFTSIndex(label: "Symbol", property: "qname", options: .code)`<br>`try db.createNodeVectorIndex(label: "Note", property: "embedding", dimensions: 384)` | Declare via `Database` (`options: .code` enables 3-byte code trigrams), never Cypher DDL |
    \\| Write, batch & upsert | `try db.write { txn in let ids = try txn.batchInsertNodes([NodeSpec(labels: ["Note"], properties: ["body": "..."])]); try txn.batchInsertEdges([EdgeSpec(from: ids[0], to: ids[1], type: "RELATES_TO")]); try txn.upsertNodeByKey(label: "Entity", keyProperty: "name", keyValue: "Alice") }` | Auto-commits on return; `try txn.hasVector(nodeID: id)` probes in O(1) |
    \\| Temporal & provenance | `try txn.assertTemporalEdge(from: a, to: b, type: "WORKS_AT", validFromMilliseconds: 1000)`<br>`try txn.forgetClosure(rootNodeIDs: [docID])` | SQL:2011 `valid_to` supersession & provenance invalidation |
    \\| Entity resolution | `let ent = try txn.resolveEntity(label: "Entity", name: "Postgre-SQL")` | `ent.nodeID`, `ent.created`, `ent.matchKind` |
    \\| Cypher & filtered search | `let rows = try db.query("MATCH (n:Note) WHERE n.embedding <=> $q < 0.4 RETURN n.body AS b", parameters: ["q": .vector(qVec)])`<br>`try db.vectorSearchFiltered(queryVector: qVec, filterProperty: "tenant", filterValue: "acme")`<br>`try db.ftsSearchFiltered(label: "Note", property: "body", query: "graph", filterProperty: "tenant", filterValue: "acme")` | `for row in rows { row["b"]?.stringValue }` |
    \\| Local GGUF embed | `let local = try LocalEmbedder(model: "bge-small")`<br>`let auto = try AutoEmbedder(database: db, label: "Note", sourceProperties: ["title", "body"], localEmbedder: local)`<br>`try auto.syncOnce()` | Accelerated via Apple `Accelerate` AMX + `Metal` GPU |
    \\| GraphRAG & hierarchy | `try db.refreshHierarchy(options: HierarchyOptions(levels: 2)); try db.setCommunitySummary(communityNodeID: cid, summary: "...")`<br>`let ctx = try db.retrieveContext(options: ContextOptions(query: "...", useLocalEmbed: true, embedModel: "bge-small", maxHops: 2, maxTokens: 1500))` | Blends Global `:Community` themes + Local PPR; also `try db.snapshotManifest()`, `try db.snapshotDiff(baseManifest: m)` |
    \\| Index & Chat | `let st = try db.indexDirectory("./docs", options: IndexOptions(embedModel: "bge-small", useLocalEmbed: true))`<br>`let chat = try LatticeChatMemory(database: db, sessionID: "s1")` | `chat.addUserMessage`, `chat.messages(asOfMilliseconds:)`, `chat.recall` |
    \\| CoW fork & merge | `let fork = try db.fork(); defer { try? fork.close() }; let diff = try fork.diff(from: db); try db.mergeFork(fork)` | Instant Copy-on-Write sandbox |
    \\
    \\## Canonical End-to-End Recipe
    \\
    \\```swift
    \\import LatticeDB
    \\
    \\let db = try Database.open(path: "knowledge.ltdb", options: OpenOptions(create: true))
    \\defer { try? db.close() }
    \\
    \\try db.createNodeFTSIndex(label: "Note", property: "body")
    \\try db.createNodePropertyIndex(label: "Entity", property: "name")
    \\try db.createNodeFTSIndex(label: "Entity", property: "name")
    \\
    \\let localEmbedder = try LocalEmbedder(model: "bge-small")
    \\let autoEmbed = try AutoEmbedder(
    \\    database: db,
    \\    label: "Note",
    \\    sourceProperties: ["title", "body"],
    \\    localEmbedder: localEmbedder
    \\)
    \\
    \\try db.write { txn in
    \\    let ids = try txn.batchInsertNodes([
    \\        NodeSpec(labels: ["Note"], properties: ["title": "Personalized PageRank", "body": "Spreading activation over graph neighbors."]),
    \\        NodeSpec(labels: ["Note"], properties: ["title": "CoW Forking", "body": "Instant in-memory sandboxes with mergeFork."]),
    \\    ])
    \\    let canonical = try txn.resolveEntity(label: "Entity", name: "LatticeDB")
    \\    _ = try txn.batchInsertEdges([
    \\        EdgeSpec(from: ids[0], to: ids[1], type: "RELATES_TO"),
    \\        EdgeSpec(from: ids[0], to: canonical.nodeID, type: "ABOUT"),
    \\    ])
    \\}
    \\
    \\try autoEmbed.syncOnce()
    \\
    \\let ctx = try db.retrieveContext(
    \\    options: ContextOptions(
    \\        query: "how does spreading activation rank neighbors?",
    \\        useLocalEmbed: true,
    \\        embedModel: "bge-small",
    \\        maxHops: 2,
    \\        maxTokens: 1500
    \\    )
    \\)
    \\print(ctx.text)
    \\```
    \\
;

pub const DOTNET_MD =
    \\# LatticeDB .NET / C# SDK Reference (`LatticeDB`)
    \\
    \\Target framework: `net8.0+` across Windows (`win-x64`, `win-arm64`), macOS (`osx-arm64`, `osx-x64`), and Linux (`linux-x64`, `linux-arm64`).
    \\
    \\## Guardrails for AI Coding Agents
    \\
    \\1. **Always dispose `Database` and explicit `Transaction` handles** (`using var db = ...`) or prefer `db.Write(tx => ...)` / `db.Read(tx => ...)`.
    \\2. **Declare indexes through methods, never Cypher DDL**:
    \\   - `db.CreateNodePropertyIndex("Entity", "key")`
    \\   - `db.CreateNodeFtsIndex("Note", "body")` / `db.CreateNodeFtsIndex("Symbol", "qname", FtsIndexOptions.Code)`
    \\   - `db.CreateNodeVectorIndex("Note", "vec", dimensions: 384)`
    \\3. **Cypher operators**:
    \\   - Vector distance: `WHERE n.vec <=> $q < 0.35 ORDER BY n.vec <=> $q`
    \\   - BM25 full-text: `WHERE n.body @@ 'encryption OR HNSW'`
    \\   - Node primary ID: `id(n)` (never Neo4j `elementId(n)`)
    \\   - Temporal point-in-time: `MATCH (a)-[:WORKS_AT]->(b) AS OF $ts RETURN b`
    \\
    \\## Canonical Usage Pattern
    \\
    \\```csharp
    \\using LatticeDB;
    \\
    \\using var db = Database.Open("vault.ltdb", new OpenOptions
    \\{
    \\    Create = true,
    \\    EncryptionKey = secretKey, // XChaCha20-Poly1305 page + WAL AEAD
    \\});
    \\
    \\db.CreateNodePropertyIndex("Entity", "key");
    \\db.CreateNodeFtsIndex("Memory", "text");
    \\db.CreateNodeVectorIndex("Memory", "vec", 128);
    \\
    \\db.Write(tx =>
    \\{
    \\    var ent = tx.UpsertNodeByKey("Entity", "key", "svc:auth", new Dictionary<string, Value>
    \\    {
    \\        ["name"] = "AuthGateway",
    \\    });
    \\
    \\    ulong[] ids = tx.BatchInsertNodes([
    \\        new NodeSpec(["Memory"], new Dictionary<string, Value>
    \\        {
    \\            ["tenant"] = "prod",
    \\            ["text"] = "Rotated Ed25519 signing keys inside XChaCha20 vault",
    \\        }),
    \\    ]);
    \\    tx.SetVector(ids[0], Embedding.HashEmbed("rotated signing keys vault", 128), "vec");
    \\    tx.AssertTemporalEdge(ids[0], ent.NodeId, "ABOUT", validFromMs: 1_735_000_000_000L);
    \\});
    \\
    \\// Pre-filtered HNSW search:
    \\VectorSearchHit[] hits = db.VectorSearchFiltered(
    \\    "Memory", "vec", Embedding.HashEmbed("signing keys", 128),
    \\    filterProperty: "tenant", filterValue: "prod", k: 5);
    \\
    \\// Incremental hierarchical Leiden + one-call GraphRAG:
    \\HierarchyStats h = db.RefreshHierarchy(new HierarchyOptions { Levels = 2 });
    \\ContextResult ctx = db.RetrieveContext(new ContextOptions("how were signing keys rotated?")
    \\{
    \\    FtsLabel = "Memory",
    \\    FtsProperty = "text",
    \\    FilterProperty = "tenant",
    \\    FilterValue = "prod",
    \\});
    \\
    \\// Zero-knowledge encrypted snapshot delta sync:
    \\byte[] manifest = db.SnapshotManifest();
    \\byte[] delta = db.SnapshotDiff(manifest);
    \\SnapshotDeltaInfo info = Database.SnapshotInspectDelta(delta);
    \\```
    \\
;

pub const ZIG_MD =
    \\# LatticeDB Native Zig 0.16+ Package Reference (`@import("lattice")`)
    \\
    \\- **Install (`build.zig.zon`, Zig 0.16.0+):**
    \\  ```bash
    \\  zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz
    \\  ```
    \\- **Wire into `build.zig`:**
    \\  ```zig
    \\  const lattice_dep = b.dependency("lattice", .{ .target = target, .optimize = optimize });
    \\  exe.root_module.addImport("lattice", lattice_dep.module("lattice"));
    \\  ```
    \\- **Gotchas:**
    \\  1. Import `@import("lattice")` directly — do **not** go through `@cImport(@cInclude("lattice.h"))` from Zig.
    \\  2. Always `defer db.close()` on opened/forked databases and `defer result.deinit()` on `QueryResult` / `QueryDetailedResult` / `ContextResult`.
    \\  3. `lattice.hashEmbed(allocator, text, .{ .dimensions = 128 })` takes 3 arguments (`HashEmbedConfig` struct), and `db.setNodeVectorByKeyInTxn(&txn, node_id, "embedding", vec)` writes vectors to scoped `(Label, property)` HNSW indexes.
    \\
    \\## Core API Contract
    \\
    \\| Task | Exact Zig Call | Notes |
    \\|---|---|---|
    \\| Open file / memory | `const db = try lattice.Database.open(alloc, "app.ltdb", .{ .create = true }); defer db.close();` | Use `lattice.MEMORY_PATH` (`":memory:"`) for RAM; `.read_only = true` for WAL snapshot readers; `.encryption_key = "..."` for XChaCha20-Poly1305 vaults |
    \\| Declare indexes | `try db.createNodePropertyIndex("File", "path");`<br>`try db.createNodeFtsIndex("Note", "body");`<br>`try db.createNodeFtsIndexWithOptions("Symbol", "qname", .{ .trigrams = true });`<br>`try db.createNodeVectorIndex("Symbol", "embedding", .{ .dimensions = 384, .metric = .cosine });` | FTS enables Porter stemming + `snake_case`/`camelCase` sub-tokens by default; `.trigrams = true` adds 3-byte code substring postings |
    \\| Write transaction | `var txn = try db.beginTransaction(.read_write); errdefer db.abortTransaction(&txn) catch {}; ... try db.commitTransaction(&txn);` | Atomic MVCC write overlay with WAL redo durability |
    \\| Spans & BLOBS | `const full = try db.putBlob(&txn, src, true);`<br>`const fn_span = try db.subspan(&txn, full, off, len);`<br>`try db.setNodeProperty(&txn, id, "body", .{ .span_val = fn_span });` | Content-addressed BLAKE3 + 32 KiB LZ4 chunks; `try db.blobsGc()` compacts fragmented chunks without rewriting nodes |
    \\| Cypher query | `var res = try db.queryWithParams(cypher, &params); defer res.deinit();` | `params` is `std.StringHashMap(lattice.PropertyValue)`; rows in `res.rows` (`row.values[i]`) |
    \\| GraphRAG context | `var ctx = try db.retrieveContext(alloc, .{ .query = "...", .use_local_embed = true, .max_hops = 2, .max_tokens = 1500 }); defer ctx.deinit();` | Fuses BM25 + HNSW + RRF + Forward-Push Local PPR |
    \\| CoW fork & merge | `const branch = try db.fork(alloc); defer branch.close();`<br>`const stats = try db.mergeFork(alloc, branch);` | Zero-copy Copy-on-Write page overlay (`stats.nodes_modified`) |
    \\
    \\## Canonical End-to-End Recipe
    \\
    \\```zig
    \\const std = @import("std");
    \\const lattice = @import("lattice");
    \\
    \\pub fn main() !void {
    \\    const allocator = std.heap.c_allocator;
    \\    const db = try lattice.Database.open(allocator, lattice.MEMORY_PATH, .{ .create = true });
    \\    defer db.close();
    \\
    \\    try db.createNodeFtsIndexWithOptions("Symbol", "qname", .{ .trigrams = true });
    \\    try db.createNodeFtsIndex("Symbol", "body");
    \\    try db.createNodeVectorIndex("Symbol", "embedding", .{ .dimensions = 64, .metric = .cosine });
    \\
    \\    {
    \\        var txn = try db.beginTransaction(.read_write);
    \\        errdefer db.abortTransaction(&txn) catch {};
    \\
    \\        const blob_span = try db.putBlob(&txn, "pub fn api_purchaseorder_2() void {} // persist purchase orders", true);
    \\        const sym = try db.createNode(&txn, &.{"Symbol"});
    \\        try db.setNodeProperty(&txn, sym, "qname", .{ .string_val = "orders.api_purchaseorder_2" });
    \\        try db.setNodeProperty(&txn, sym, "body", .{ .span_val = blob_span });
    \\
    \\        const vec = try lattice.hashEmbed(allocator, "persist purchase orders", .{ .dimensions = 64 });
    \\        defer allocator.free(vec);
    \\        try db.setNodeVectorByKeyInTxn(&txn, sym, "embedding", vec);
    \\        try db.commitTransaction(&txn);
    \\    }
    \\
    \\    var res = try db.query(
    \\        "MATCH (s:Symbol) WHERE s.qname @@ 'order' AND s.body @@ 'purchasing' RETURN s.qname, text(s.body)",
    \\    );
    \\    defer res.deinit();
    \\    for (res.rows) |row| {
    \\        std.debug.print("{s}: {s}\n", .{ row.values[0].string_val, row.values[1].string_val });
    \\    }
    \\}
    \\```
    \\
;

test "agent_docs topic lookup and skill installation" {
    try std.testing.expectEqual(Topic.overview, Topic.fromString("").?);
    try std.testing.expectEqual(Topic.zig, Topic.fromString("zon").?);
    try std.testing.expectEqual(Topic.typescript, Topic.fromString("ts").?);
    try std.testing.expectEqual(Topic.java, Topic.fromString("gradle").?);
    try std.testing.expectEqual(Topic.swift, Topic.fromString("ios").?);
    try std.testing.expectEqual(Topic.dotnet, Topic.fromString("csharp").?);
    try std.testing.expectEqual(Topic.cypher, Topic.fromMcpUri("lattice://docs/cypher").?);
    try std.testing.expect(Topic.fromMcpUri("lattice://schema") == null);

    const tmp_dir = "/tmp/lattice_agent_skill_test";
    compat.fs.cwd().deleteTree(tmp_dir) catch {};
    defer compat.fs.cwd().deleteTree(tmp_dir) catch {};

    try installSkill(tmp_dir);

    const skill_file = try compat.fs.cwd().openFile(tmp_dir ++ "/SKILL.md", .{});
    defer skill_file.close();
    try std.testing.expect((try skill_file.stat()).size == SKILL_MD.len);

    for (Topic.reference_topics) |t| {
        var buf: [256]u8 = undefined;
        const p = try std.fmt.bufPrint(&buf, "{s}/references/{s}.md", .{ tmp_dir, t.slug() });
        const rf = try compat.fs.cwd().openFile(p, .{});
        defer rf.close();
        try std.testing.expect((try rf.stat()).size == t.markdown().len);
    }
}

test "repo skills/latticedb matches compiled agent_docs byte-for-byte" {
    const allocator = std.testing.allocator;

    const normalizeLf = struct {
        fn run(alloc: std.mem.Allocator, raw: []const u8) ![]u8 {
            var out = try alloc.alloc(u8, raw.len);
            var n: usize = 0;
            for (raw, 0..) |ch, i| {
                if (ch == '\r' and i + 1 < raw.len and raw[i + 1] == '\n') continue;
                out[n] = ch;
                n += 1;
            }
            return alloc.realloc(out, n);
        }
    }.run;

    const skill_file = compat.fs.cwd().openFile("skills/latticedb/SKILL.md", .{}) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer skill_file.close();
    const skill_size: usize = @intCast((try skill_file.stat()).size);
    const skill_raw = try allocator.alloc(u8, skill_size);
    defer allocator.free(skill_raw);
    _ = try skill_file.preadAll(skill_raw, 0);
    const skill_bytes = try normalizeLf(allocator, skill_raw);
    defer allocator.free(skill_bytes);
    try std.testing.expectEqualStrings(SKILL_MD, skill_bytes);

    for (Topic.reference_topics) |t| {
        var buf: [256]u8 = undefined;
        const p = try std.fmt.bufPrint(&buf, "skills/latticedb/references/{s}.md", .{t.slug()});
        const rf = try compat.fs.cwd().openFile(p, .{});
        defer rf.close();
        const rsize: usize = @intCast((try rf.stat()).size);
        const rraw = try allocator.alloc(u8, rsize);
        defer allocator.free(rraw);
        _ = try rf.preadAll(rraw, 0);
        const rbytes = try normalizeLf(allocator, rraw);
        defer allocator.free(rbytes);
        try std.testing.expectEqualStrings(t.markdown(), rbytes);
    }
}
