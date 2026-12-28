# LatticeDB 0.23.0 Release Notes

## Summary

- **Native GGUF Cross-Encoder Reranker & Inline Cypher `rerank()`**: Built-in sequence-classification inference head (`classifier.weight`/`output.weight`, `ms-marco-minilm` preset, or bi-encoder cosine fallback) accelerated via Apple `Accelerate` AMX, Apple `Metal` GPU, and cross-platform SIMD, exposed across Cypher `rerank(query, doc[, model])`, `lattice_local_rerank`, `ContextOptions` v3 second-stage reranking, and all language bindings.
- **Temporal Cypher `MATCH ... AS OF`**: First-class point-in-time graph pattern queries (`MATCH (a)-[r:WORKS_AT]->(b) AS OF $ts`) enforcing `[valid_from, valid_to)` validity intervals across every matched node and relationship—including anonymous relationships and variable-length paths.
- **Incremental Directory, Codebase & Markdown/Obsidian Knowledge-Graph Indexer**: Zero-config `lattice index <dir> <db>` CLI and `index_directory` / `indexDirectory` / `IndexDirectory` API materializing `:Document`, `:Section`, and `:Symbol` graphs (`[[WikiLinks]]`, YAML frontmatter, lexical symbols across 11 languages, resolved `:IMPORTS`, inline `:MENTIONS`) with O(1) SHA-256 unchanged-file skipping and deleted-file pruning.
- **Drop-In Agent Framework Adapters**: Zero-dependency `LatticeChatMemory`, `LatticeRetriever`, `LatticeLoader`, and `LatticeVectorStore` adapters for LangChain, LlamaIndex, Vercel AI SDK, and custom agents across Python, TypeScript, Go, Java, and Swift.
- **WebAssembly Engine (`lattice.wasm`) & Interactive Browser Playground**: Pure-Zig `wasm32-wasi` build target (`zig build wasm`, `1.9 MB` binary) running the full B+Tree, Two-Tier SQ8 HNSW, BM25 FTS, Cypher, Forward-Push PPR, and Copy-on-Write `fork`/`diff`/`merge` engine in the browser at [latticedb.org/playground.html](https://latticedb.org/playground.html).
- **Zero-Config Multi-Platform Java JAR (`org.latticedb:latticedb`, JDK 17+) & Automated SwiftPM Binary Releases**: Single-binary Zig-compiled JNI libraries bundled for all 6 OS/arch targets inside the Maven/Gradle JAR with content-addressed auto-extraction, plus universal macOS/iOS/iOS-Simulator `LatticeDBCore.xcframework` Swift 6 releases.

## Highlights

- **Built-In GGUF Cross-Encoder Reranking**:
  - Extends LatticeDB's memory-mapped GGUF BERT engine with pooled `tanh` + linear classification heads (`sigmoid(logit)` in `[0.0, 1.0]`) and WordPiece/SentencePiece pair encoding (`[CLS] query [SEP] doc [SEP]` with `token_type_ids = 0 / 1`), falling back automatically to L2-normalized bi-encoder cosine similarity on bi-encoder `.gguf` models.
  - Curated `ms-marco-minilm` (`reranker`) preset auto-downloads and caches under `~/.cache/latticedb/models`.
  - Integrated directly into Cypher (`RETURN n.title, rerank($q, n.body) AS score ORDER BY score DESC`) and `retrieveContext` v3 (`use_local_rerank` / `rerank_model` / `rerank_property`).
- **Temporal Cypher `MATCH ... AS OF <expr>`**:
  - Evaluates `<expr>` (integer literal, parameter `$ts`, or scalar expression) once per clause and filters all matched nodes and relationships against `[valid_from, valid_to)`.
  - Pairs naturally with `LatticeChatMemory` and GraphRAG `retrieveContext(asOf=...)` for time-travel agent debugging and bitemporal fact tracking.
- **Incremental Codebase & Vault Graph Indexer**:
  - Parses Markdown headings, YAML frontmatter tags/aliases, `[[WikiLinks]]`, Markdown links, inline backtick code symbol `:MENTIONS`, and lexical declarations/imports across Zig, Python, TypeScript/JavaScript, Go, Rust, Java, Swift, C, and C++.
  - Tracks per-file SHA-256 content hashes on `:Document` nodes so subsequent `lattice index` runs skip unchanged files in O(1), re-chunk modified files, and prune deleted files while respecting `.gitignore`.
- **Every Language Client at Full `0.23.0` Parity**:
  - **Python (`latticedb`)**: `native_rerank`, `db.index_directory`, `ContextOptions` v3, and `latticedb.integrations` (`LatticeChatMemory`, `LatticeRetriever`, `LatticeLoader`, `LatticeVectorStore`).
  - **TypeScript (`@hajewski/latticedb`)**: `nativeRerank`, `db.indexDirectory`, `ContextOptions` v3, `@hajewski/latticedb/integrations`, and raised 4 MiB Koffi FFI call stacks fixing Windows async queries.
  - **Go (`github.com/jeffhajewski/latticedb/bindings/go`)**: `NativeRerank` / `embedding.NativeRerank`, `db.IndexDirectory`, `ContextOptions` v3, `ChatMemory`, and `RunCLI`.
  - **Java (`org.latticedb:latticedb`, JDK 17+)**: Self-contained 6-platform bundled JNI JAR, `Transaction.batchInsertNodes`/`batchInsertEdges`, `Database.resolveEntity`, `Embedding.localEmbed`/`localEmbedBatch`/`localModelInfo`/`localRerank`/`LocalEmbedder`, `ContextOptions` v3, `Database.indexDirectory`, `LatticeChatMemory`, and `LatticeCLI`.
  - **Swift (`latticedb-swift`, Swift 6, macOS 13+ / iOS 16+)**: `Embedding.localEmbed`/`localRerank`/`LocalEmbedder`, `Database.indexDirectory`, `ContextOptions` v3, `LatticeChatMemory`, and automated multi-platform XCFramework SwiftPM releases.

## API Notes

- **C API (`include/lattice.h`, additive & ABI-compatible)**:
  - `lattice_local_rerank`
  - `lattice_context_options_v3`, `lattice_retrieve_context_v3`, `lattice_retrieve_context_txn_v3`
  - `lattice_index_options`, `lattice_index_stats`, `lattice_index_directory`
  - WebAssembly helpers (`lattice_wasm_*`) compiled on `wasm32` targets
- **CLI**:
  - `lattice index <dir> <db> [--embed-model=<spec>|--hash-embed] [--max-file-bytes=N] [--chunk-chars=N] [--no-prune] [--no-gitignore]`

## Upgrade Notes

- **No file format change and no migration.** Existing Format-5 `.ltdb` databases open and run as-is.
- **Java Maven coordinates:** Updated Maven Central coordinates to `org.latticedb:latticedb` targeting Java 17+ (compatible with JDK 17, 21, and 25) with bundled Linux, macOS, and Windows (`x86_64` & `aarch64`) native libraries.

## Validation Notes

- Cross-compiled `shared`, `jni`, and `cli` across `x86_64-linux-gnu`, `aarch64-linux-gnu`, `x86_64-macos`, `aarch64-macos`, `x86_64-windows-gnu`, and `aarch64-windows-gnu`, plus `zig build wasm` (`wasm32-wasi`).
- Zig unit & library tests (`1,131` passed), integration tests (`622` passed), crash-recovery tests (`89` passed), and Linux container matrix (`debian-bookworm`, `ubuntu-22.04`, `ubuntu-24.04`, `alpine-3.19`, `fedora-40`) passed.
- Python, TypeScript (`198` tests across Linux/macOS/Windows), Go, Java (Linux/macOS/Windows on JDK 17), and Swift 6 (`8` suites on macOS) passed.
