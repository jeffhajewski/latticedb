# LatticeDB 0.25.0 Release Notes

## Summary

- **Zero-Copy 16-Byte `Span` Value Type & Content-Addressed `BLOBS` B+Tree (`src/storage/blobs.zig`)**:
  - New `LATTICE_VALUE_SPAN` (`type = 9`) property value (`{ blob_id: u64, offset: u32, length: u32 }`, 16 bytes — preserving `sizeof(lattice_value) == 24` across all 64-bit platforms) pointing into immutable, BLAKE3-256 content-addressed blobs stored inside the same `.ltdb` file (`TreeId.blobs`, header slot 15).
  - Packs small blobs (`< 32 KiB`) without crossing chunk boundaries and splits larger blobs across consecutive `32 KiB` pure-Zig LZ4-compressed chunks, keeping `node` B+Tree records compact (`82.2 B/node` at 5 million symbols & 10 million edges in a single `4.09 GB` database file).
  - **468x lower 8-thread reader `p99` tail latency under live metadata commits** (`384.88 ms` $\rightarrow$ `0.82 ms`, `33,442 queries/s`) and **57–63x smaller logical WAL commits** (`320 KiB` vs. `18.1–20.1 MiB` page WAL for 5,000 flag updates).
- **Scan-Resistant Cold-Read Buffer Pool Slot (`fetchPageCold`) & Decompressed Chunk Cache**:
  - `BufferPool.fetchPageCold` recycles a single dedicated unpinned clean frame without advancing the global Clock hand, preventing streaming blob scans from evicting warmed graph or index pages, paired with a bounded lazy decompressed-chunk cache (`min(8 MiB, pool / 8)`).
- **Deferred Reader-Safe Reference Counting & Node-Free Online Compaction (`lattice blobs gc`)**:
  - Per-transaction net refcount deltas update each touched blob record at most once at commit, defer zero-reference removals until older MVCC readers close (supporting zero-write resurrection if identical bytes return), and repack `< 50%`-live chunks via `lattice blobs gc` / `blobs_gc()` / `blobsGc()` **without rewriting any pointing graph node or edge records** (`2.56x` faster than WiscKey-style value-log compaction).
- **Identifier Sub-Tokenization, Default Porter Stemming & Opt-In 3-Byte Trigram Infix Index (`src/fts/`)**:
  - New FTS indexes enable **Porter stemming** and **compound identifier sub-tokenization** (`snake_case`, `camelCase`, `ACRONYMWord`, and multi-letter/digit boundaries) out of the box—so searching `purchaseorder` or `purchaseorders` immediately matches `api_purchaseorder_2` and `parseXMLPurchaseOrders2` while keeping single-letter type/ID tokens (`u32`, `f64`, `w100000`) intact.
  - Added `*infix*` wildcard query syntax (`WHERE n.symbol @@ '*chaseord*'`) across all FTS indexes and unindexed `@@` expressions.
  - Added opt-in **positionless 3-byte trigram postings** (`trigrams=True` / `preset="code"` in Python & TypeScript, `lattice_node_fts_index_create_with_options` / `lattice_edge_fts_index_create_with_options` in C) stored in the same `fts_dict` B+Tree under a `\x01` prefix with zero-disk `fts_reverse` witness verification—enabling sub-millisecond `*infix*` intersection and plain-term substring fallback (e.g., `order` or `query` matching `api_purchaseorder_2` and `api_querybuilder_2` with zero multi-word trigram false positives).
- **Inline Short Full-Text Posting Lists (`<= 128 B`) in `fts_dict` B+Tree Leaves (`src/fts/`)**:
  - Varint-encoded positional BM25 posting lists up to `128 B` are packed directly inside `fts_dict` B+Tree leaves (`posting_page = 0`), spilling seamlessly to tail-tracked `4 KiB` posting pages above `128 B` (lazily gated by `ReaderReason.inline_fts_postings` = `0x40`, format 6).
  - Eliminates 1-page-per-rare-token bloat on source code and technical corpora: shrinks multi-language codebase graphs by **5.03x** (`58.04` $\rightarrow$ `11.55 MiB`, smaller than SQLite Inline WAL + FTS5) and 200-commit repository history graphs by **2.93x** (`156.08` $\rightarrow$ `53.26 MiB`).
- **First-Class Native Zig Package Manager Client (`zig fetch` / `build.zig.zon` / `@import("lattice")`)**:
  - `build.zig` now cleanly guards repo-only test, benchmark, JNI, and website targets so external Zig `0.16.0+` consumers can run `zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz` and import `dep.module("lattice")` directly with zero C ABI marshaling overhead.
  - Re-exported the high-level client surface (`Database`, `OpenOptions`, `QueryResult`, `Span`, `BlobsGcStats`, `FtsIndexOptions`, `NodeVectorIndexConfig`, `ContextOptions`, `ContextResult`, `GraphDiff`, `MergeStats`, `local_embed`, `snapshot_delta`) at the root of `@import("lattice")`, added [`examples/zig`](../examples/zig), [`book/src/api/zig.md`](../book/src/api/zig.md), `lattice docs zig`, and `/llms-zig.txt`.
- **Zero-Copy `Span` Full-Text Search, Moved-Span Skip & Full 9-Language SDK Parity**:
  - Declared FTS indexes (`@@`) index `Span` properties natively without storing duplicate text, skip re-tokenizing moved code symbols when old and new span slices have identical bytes (**89.1%** of BM25 re-indexing skipped across 200 real Git commits), and hydrate `fts_highlight()` / `retrieveContext` lazily for returned rows only.
  - Full `Span`, `put_blob`/`putBlob`, `Span.slice`/`subspan`, `read_span`/`readSpan`, `blobs_gc`/`blobsGc`, and `FtsIndexOptions` (`trigrams` / `preset="code"`) parity across Zig, C, Python, TypeScript/Node.js, Browser/Edge WebAssembly, Rust, Go, Java, .NET, and Swift 6 (`latticedb-swift`).

## Cypher & API Additions

- **Cypher Functions**:
  - `blob(string_or_bytes)` — stores an immutable, BLAKE3-deduplicated blob and returns a full `Span`
  - `subspan(span, offset, length)` — derives a zero-copy byte slice (enforcing UTF-8 character boundaries on text blobs)
  - `byte_size(span)` — returns `span.length` in O(1) without loading blob chunks
  - `text(span)` / `bytes(span)` — explicitly hydrates UTF-8 `STRING` or raw `BYTES`
- **C API (`include/lattice.h`, additive & ABI-compatible)**:
  - `LATTICE_VALUE_SPAN = 9`, `lattice_span`
  - `lattice_blob_put`, `lattice_span_read`, `lattice_blobs_gc`
  - `lattice_fts_index_options`, `lattice_node_fts_index_create_with_options`, `lattice_edge_fts_index_create_with_options`
- **CLI**:
  - `lattice blobs gc <db_path>` — online node-free chunk compaction
  - `lattice check <db_path>` — verifies `BLOBS` chunk integrity, BLAKE3 digests, and reference-count parity against all live node and edge spans
