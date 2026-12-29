# Spans and Content-Addressed Blobs Design

> **Status: proposed (Phase 1 go/no-go benchmark complete; ready for Phase 2 engine implementation).**
> Reproducible Phase 1 numbers come from `zig build span-benchmark` (`tests/benchmark/span_blob_benchmark.zig`).

## Summary

LatticeDB gains one general-purpose property value type: a **16-byte `Span`** (`tag = 9`) that points into immutable, content-addressed (`BLAKE3-256`) blobs stored inside the same `.ltdb` database file. Large text and binary payloads stay compressed on cold pages until a query explicitly asks for them via `text()` or `bytes()`, while node metadata, labels, and edges stay small enough to pack densely in the buffer pool.

The primitive is completely workload-agnostic. Documents and overlapping RAG chunks, agent execution traces and repeated system prompts, training-data lineage, message/attachment archives, and source-code symbol graphs all use the exact same `Span` type without workload-specific engine code.

| Decision | Choice | Reason |
| :--- | :--- | :--- |
| Where large payloads live | Same `.ltdb` file, in one new `BLOBS` B+Tree (`blobs_root_page` in `LTX4` header) | Preserves single-file backups, `EncryptedVfs`, WAL recovery, and page freelists |
| What a property holds | 16-byte `Span { blob_id: u64, offset: u32, length: u32 }` (`17 B` on disk) | Fits inside the existing 16-byte `PropertyValue` / `lattice_value` union (0% RAM overhead on non-span workloads, 0 C-ABI struct-stride break, up to 4 GiB per blob) |
| Binary vs. UTF-8 text | Both first-class (`blob(string)` sets `is_text = 1`, `blob(bytes)` sets `is_text = 0`) | Serves structured binary artifacts as cleanly as prose, JSON, and code |
| When payload bytes load | Only through explicit `text(span)`, `bytes(span)`, or C ranged reads | Traversals, filters, `properties(n)`, and the changefeed never pull megabytes by accident |
| Durability & replication | Standard logical WAL (`PayloadType.blob_put`) | Measured `62–137 MB/s` WAL throughput (`70–609 MB/s` with sharing/dedup) already clears the `50 MB/s` target without unlogged direct-write recovery hazards |
| Chunking & codec | `32 KiB` default chunks (`16/32/64 KiB` tunable), per-chunk `LZ4` with automatic `RAW` fallback | Halves cold search-finalist read amplification vs. `64 KiB` while keeping `>85%` of LZ4 savings and zero expansion on high-entropy binary |
| Version/temporal history | Graph schema (`:Current` label + scoped indexes), not engine code | Removing a label already removes the node from scoped property, FTS, and vector indexes |
| External sidecar files | Out of scope for v1 | Breaks single-file atomicity, backup, and `serialize()` before there is proof of need |

---

## Goals and Scope

The feature succeeds if a query that traverses relationships and filters or projects entity metadata (`key`, `kind`, `status`, timestamps) costs the **same** whether each entity also carries a 100-byte payload or a 100 KB payload.

### Goals
- Store millions of graph entities alongside gigabytes of text or binary payloads in a single `.ltdb` file on a machine with a 1–2 GB buffer cache.
- Slice any byte range (`subspan`) out of an existing blob—nested sections, overlapping RAG windows, or message excerpts—at 17 bytes per property without copying payload bytes.
- Store identical content once across entities, runs, revisions, and Copy-on-Write forks via `BLAKE3-256` content addressing.
- Keep existing databases, queries, memory budgets, and C ABI layouts 100% unchanged when spans are not used.

### Non-Goals (v1)
- External blob sidecar files or object-storage pointers.
- Multi-gigabyte streaming media (video/RAW imagery > 4 GiB per single blob; arbitrarily long streams are represented as `List<Span>`).
- Mutable in-place edits inside an existing blob (blobs are immutable; edits create a new blob and release the old reference count).

### When to Use `Span` vs. Plain `STRING` / `BYTES`
Three conditions mark a strong fit: **graph metadata is much smaller than payload bytes**, **payloads rarely mutate in place**, or **bytes are shared across nested/overlapping slices or repeated entities**.
- **Use plain `STRING` / `BYTES`** for standalone short values under **~256 bytes** (identifiers, names, titles, status flags, short facts). A unique standalone blob adds ~105 bytes of `BLOBS` hash and metadata entries, so wrapping unique 40-byte titles in `blob()` wastes space and adds an indirection.
- **Use `Span` (`blob()` / `subspan()`)** for payloads **>= 512 bytes**, any slice of a larger parent payload (regardless of slice length, since `subspan()` adds zero `BLOBS` tree entries), or smaller values with high duplication across nodes.

---

## Verified Engine Baseline & Phase 1 Go/No-Go Benchmark

### What the Engine Does Today (Verified in `src/`)

| Subsystem | Current Source Behavior | Effect With Large Inline Payloads |
| :--- | :--- | :--- |
| **Edges** (`src/graph/edge.zig`) | Stored as 27-byte keys `(src, dir, type, dst, eid)` with empty values | **None:** typed edge hops never touch node records |
| **Medium values (`<= 2,030 B`)** (`src/storage/btree.zig`) | Kept inline on 4 KB `TreeIndex.node` leaves (`split_safe_inline_limit`) | ~900 B payloads pack only ~4 nodes/leaf instead of ~40, bloating hot node working set ~9× |
| **Large values (`> 2,030 B`)** (`src/storage/btree.zig`, `src/graph/node.zig`) | Spill to LZ4-compressed `OVERFLOW` chains (`64 MiB` max), but `NodeStore.getProperty` calls `BTree.get` -> `materializeStoredValue` | Reading `n.kind` allocates the full buffer, fetches every overflow page via hot `bp.fetchPage`, LZ4-decompresses, and verifies CRC32C before discarding the payload |
| **Metadata updates** (`src/graph/node.zig`) | `NodeStore.update` rewrites the whole serialized node record (WAL logs property deltas, but B+Tree rewrites the record) | Flipping an integer flag re-reads, frees, LZ4-recompresses, and rewrites multi-KB overflow chains |
| **Snapshot readers** (`src/storage/database.zig`) | `captureTxnSnapshotsForCommit` deep-clones `TxnNodeState` (`PropertyValue.clone`) into every active reader's `TxnOverlay` | A flag update copies full payload text onto the heap once per open reader |
| **Buffer pool** (`src/storage/buffer_pool.zig`) | Shared Clock pool; `fetchPageCold` exists for exact `f32` vector rescoring (`last_cold_frame`), but `BTree` never uses it | Payload pages sweep the Clock hand and evict hot node and edge leaves |
| **Late projection** (`src/query/planner.zig`) | `ORDER BY`, `SKIP`, and `LIMIT` run *underneath* `planReturn` (except on `RETURN DISTINCT` or aggregates) | `RETURN n.key, text(n.body) ORDER BY n.key LIMIT 20` evaluates `text()` only 20 times |

### Phase 1 Go/No-Go Benchmark Results (`zig build span-benchmark`)

Before writing engine code, `tests/benchmark/span_blob_benchmark.zig` tested **Variant A (Inline payload on `:Entity`)** against **Variant B (Split payload on linked `:Payload` node, allocated in a separate `N+1..2N` ID range to model a separate `BLOBS` B+Tree)** across three generic distributions on Apple Silicon NVMe with macOS `fcntl(fd, F_NOCACHE, 1)` enabled (0% OS page-cache assistance) and a `210 B / entity` cache budget (`50 MB` at 250K entities / 1M edges, equivalent to `1 GB` at 5M entities; `10 MB` at 50K entities for 128-d HNSW vectors):

| Metric | `sliced_parent` (~896 B slices) A vs. B | `heavy_tail` (75% 256B .. 0.5% 128KB) A vs. B | `high_dedup` (5 KB payloads) A vs. B |
| :--- | :--- | :--- | :--- |
| **Raw payload ingested** | `213.6 MB` | `481.9 MB` | `1,220.7 MB` |
| **`.ltdb` size (A → B → B-Shared)** | `1,669 → 1,699 → 482 MB` (**3.46×**) | `1,861 → 1,897 MB` *(unique)* | `1,877 → 1,922 → 317 MB` (**5.92×**) |
| **Pure storage load (`WAL+BTree`)** | `62.5` vs `64.6 MB/s` (`70.5` shared) | `112.0` vs `106.5 MB/s` | `137.3` vs `123.7 MB/s` (**`519.0` dedup**) |
| **2-hop Filtered Names (Warmed Pool p95)** | `1.38` vs **`0.56 ms`** (**`2.45×`**) | `1.77` vs **`0.58 ms`** (**`3.03×`**) | `2.45` vs **`0.60 ms`** (**`4.10×`**) |
| **2-hop Filtered BufferPool misses/op** | `13.8` vs **`5.2 m/op`** | `14.8` vs **`5.2 m/op`** | `19.6` vs **`5.2 m/op`** |
| **FTS Top-20 Names (Cold SSD p95)** | `4.92` vs `6.83 ms` (`0.72×`) | `4.02` vs `6.64 ms` (`0.61×`) | `6.12` vs `7.63 ms` (`0.80×`) |
| **Vector Top-20 Names (Cold SSD p95 @50K)** | `16.96` vs `14.92 ms` (`1.14×`) | `17.28` vs `14.96 ms` (`1.15×`) | `15.87` vs `19.58 ms` (`0.81×`) |
| **10K Flag Updates (0 readers)** | `1,440` vs **`274 ms`** (**`5.3×`**, `43×` @50K) | `1,529` vs **`267 ms`** (**`5.7×`**, `33×` @50K) | `4,656` vs **`348 ms`** (**`13.4×`**, `62×` @50K) |
| **10K Flag Updates (4 open readers)** | `2,245` vs **`34.6 ms`** (**`65.0×`**) | `3,108` vs **`32.8 ms`** (**`94.8×`**) | `5,359` vs **`30.2 ms`** (**`177.5×`**) |
| **Snapshot RAM copied (4 readers)** | `42.8` vs **`7.44 MB`** (**`5.8×` less**) | `85.1` vs **`7.44 MB`** (**`11.4×` less**) | `204.0` vs **`7.44 MB`** (**`27.4×` less**) |

#### Conclusions That Shape Variant C
1. **Payload invariance confirmed (`0.56 / 0.58 / 0.60 ms` p95):** Once the constrained `BufferPool` warms (still under `F_NOCACHE=1`), Variant B clears `3.0×–4.1×` on `heavy_tail` and `high_dedup` (`< 1` node miss/query). *(From an ice-cold 0%-filled BufferPool, 7.8 of Variant B's 13.9 misses/query are compulsory first-touch `TreeIndex.edge` misses, bounding cold-start speedup to `1.23×–1.71×` by Amdahl's Law.)*
2. **Why Variant C (`Span`) is strictly superior to Variant B (split nodes):** Variant B regressed on FTS (`0.5×–0.8×`) and Vector + Text (`0.27×–0.41×`) because splitting payloads onto a second `:Payload` node added `+25.3 MB` of `[:HAS_PAYLOAD]` edges and forced `WITH` / 2-node joins that blocked `vectorLimitHint` pushdown in `planner.zig`. Keeping a 16-byte `Span` directly on `:Entity` (Variant C) preserves single-node FTS and Vector `LIMIT` pushdown while retaining 100% of Variant B's traversal, write (`13×–177.5×`), RAM (`27.4×`), and dedup (`3.5×–5.9×`) gains.
3. **Standard WAL is fast enough (`62.5 – 137.3 MB/s`):** Pure `WAL + B+Tree` storage writes easily exceed the `50 MB/s` threshold, eliminating any need for unlogged direct-page writes in v1.

---

## Data Model

Users see one new property value type, **`Span`**. Blobs and chunks exist purely behind it.

### `Blob` (Internal)
An immutable byte sequence identified internally by a monotonic `blob_id: u64` (`>= 1`) and content-addressed by its 32-byte `BLAKE3-256` digest. Writing identical bytes with the same text/binary mode returns the existing `blob_id` and increments its reference count upon commit.

### `Span` (Public Value Type, Tag `9`)
A 16-byte value descriptor stored inline in node, edge, list, or map properties:

```zig
pub const Span = extern struct {
    blob_id: u64, // Internal blob identifier (>= 1)
    offset: u32,  // Byte offset within the blob
    length: u32,  // Byte length of this slice
};
```

- **Why 16 bytes (`u64, u32, u32`) instead of 24 bytes (`u64, u64, u64`):** Every existing union arm in `PropertyValue` (`src/core/types.zig`), `ResultValue` (`src/storage/database.zig`), and `struct lattice_value` (`include/lattice.h`) is at most **16 bytes** (`ptr + len`), making every value 24 bytes in memory. A 16-byte `Span` fits inside the existing union with **zero memory overhead** on non-span workloads, preserves `sizeof(lattice_value) == 24` across all FFI bindings, shrinks on-disk node serialization to **17 bytes** (`1B tag + 16B`), and supports up to **4 GiB (`4,294,967,295` bytes)** per single blob. Streamed payloads exceeding 4 GiB use `List<Span>`.
- **On-disk property wire format (`src/graph/node.zig`):**
  `| Tag = 9 (u8) | blob_id (u64 LE) | offset (u32 LE) | length (u32 LE) |` (`17 bytes` total).

### Semantic Rules
1. **Bounds invariant:** `(@as(u64, offset) + @as(u64, length)) <= blob.byte_length`, verified when `blob()` or `subspan()` executes.
2. **UTF-8 invariant (`is_text = 1`):** `blob(string)` validates UTF-8 once on write. `subspan(text_span, rel_off, len)` verifies in $O(1)$ that neither `start = span.offset + rel_off` nor `end = start + len` (when `end < blob.byte_length`) lands on a UTF-8 continuation byte (`(b & 0xC0) != 0x80`). `subspan(binary_span, rel_off, len)` performs zero byte reads—only arithmetic bounds checking.
3. **Value equality & ordering:** Two spans are equal iff `(blob_id, offset, length)` match. Comparing underlying content requires `text(a) = text(b)` or `bytes(a) = bytes(b)`. In `PropertyIndex` ordered key encoding (`src/graph/property_index.zig`), `Span` gets its own type order group encoded as `blob_id_be || offset_be || length_be` (`16 bytes`), supporting exact equality indexes and `DISTINCT` without loading payload bytes.
4. **Containers:** Spans may sit inside `LIST` and `MAP` values (e.g., an ordered `List<Span>` for multi-part streamed agent outputs). Reference counting walks nested containers recursively.
5. **Zero-reference discard:** A blob created in a transaction that ends with zero referencing spans at commit (or whose transaction aborts) is discarded without touching disk.

---

## Storage Layout

### File Header & Compatibility (`src/storage/page.zig`)
All 16 slots (`0..15`) of `FileHeader.tree_roots` are already assigned (`TreeIndex.node = 0` .. `edge_property_index = 15`). `FileHeader` is currently **232 bytes** inside the 4,096-byte header page and includes the format-4+ `LTX4` extension block (`EXTENSION_MAGIC = 0x3458_544C`), where `vector_sq8_segment_page: PageId` resides.

1. Append `blobs_root_page: PageId` (`u32`, initialized to `NULL_PAGE = 0`) immediately after `vector_sq8_segment_page` in `FileHeader` (`@sizeOf(FileHeader)` becomes `236` bytes), and include `blobs_root_page` in `computeSq8SyncTag`.
2. Bump `FORMAT_VERSION` to `6` (`BLOBS_READER_VERSION: u16 = 6`) and add `ReaderReason.blobs: u16 = 0x20`.
3. **Lazy compatibility upgrade:** `blobs_root_page` stays `NULL_PAGE` and `min_reader_version` is **not** raised until a transaction actually commits the first blob/span (`page_manager.raiseMinReaderVersionNow(ReaderReason.blobs)`). Databases that do not use spans remain 100% readable by format-4/5 releases.

### `BLOBS` B+Tree Key/Value Schema
All blob catalog, hash-dedup, chunk, and deferred-reclamation records share a single B+Tree rooted at `blobs_root_page`, partitioned by a 1-byte key prefix (`u64` IDs in keys are **big-endian** so monotonic allocations append cleanly at the right edge of leaf runs):

| Prefix | Key Layout | Value Layout | Purpose |
| :--- | :--- | :--- | :--- |
| `0x00` | `0x00 \|\| "meta"` (`5 B`) | `next_blob_id: u64 LE, next_chunk_id: u64 LE` (`16 B`) | Monotonic ID counters persisted inside `BLOBS` |
| `0x01` | `0x01 \|\| is_text (u8) \|\| blake3[32]` (`34 B`) | `blob_id: u64 LE` (`8 B`) | Content-addressed lookup (`is_text`: `0 = binary`, `1 = UTF-8 text`) |
| `0x02` | `0x02 \|\| blob_id_be[8]` (`9 B`) | `BlobMeta` (`64 B`, see below) | Blob length, hash, flags, refcount, and chunk location |
| `0x03` | `0x03 \|\| chunk_id_be[8]` (`9 B`) | `ChunkHeader (12 B) \|\| payload_bytes` | Compressed or raw chunk bytes + live-byte accounting |
| `0x04` | `0x04 \|\| release_epoch_be[8] \|\| blob_id_be[8]` (`17 B`) | Empty (`0 B`) | Deferred zero-ref removal queue (used only when `active_readers > 0`) |

Keying `0x01` by `(is_text, blake3)` preserves the distinction between `STRING` and `BYTES` (`blob(string)` enforces UTF-8 codepoint boundaries on `subspan()` and participates in FTS without read-time UTF-8 re-validation, whereas `blob(bytes)` permits arbitrary byte-offset `subspan()` slicing in $O(1)$ without touching disk—even if a binary payload accidentally happens to form valid UTF-8 byte sequences).

#### `BlobMeta` (`0x02` Value, 64 Bytes Fixed Little-Endian)
```zig
pub const BlobMeta = extern struct {
    byte_length: u32,           // Total uncompressed blob size (0 .. 4 GiB - 1)
    flags: u8,                  // bit 0: is_text (1 = UTF-8 text blob, 0 = raw binary blob)
    reserved: [3]u8 = .{ 0, 0, 0 },
    blake3_hash: [32]u8,        // BLAKE3-256 content digest
    ref_count: u64,             // Committed span reference count (0 while queued in 0x04)
    first_chunk_id: u64,        // Starting chunk_id in 0x03
    chunk_count: u32,           // >= 1 for non-empty blobs, 0 for 0-byte blob
    offset_in_first_chunk: u32, // Non-zero only for packed small blobs (chunk_count == 1)
};
```

#### `ChunkHeader` (`0x03` Value Prefix, 12 Bytes Fixed Little-Endian)
```zig
pub const ChunkCodec = enum(u8) {
    raw = 0,
    lz4 = 1,
};

pub const ChunkHeader = extern struct {
    codec: ChunkCodec,          // 0 = raw uncompressed, 1 = LZ4 block (src/storage/lz4.zig)
    flags: u8 = 0,              // bit 0: packed_multi_blob
    reserved: u16 = 0,
    raw_length: u32,            // Uncompressed chunk length (1 .. CHUNK_SIZE)
    live_bytes: u32,            // Bytes still referenced by live blobs (0 .. raw_length)
    // Followed immediately by compressed (or raw) payload bytes.
};
```

### Chunking, Packing, and Cold Buffer-Pool Path

1. **Chunk size (`32 KiB` default):**
   - Content is split into chunks of `CHUNK_SIZE = 32 * 1024` bytes (`16 KiB` and `64 KiB` benchmarked during Phase 2 validation).
   - At ~2.4× LZ4 text compression, a `32 KiB` chunk occupies `~13.5 KiB` (**3–4 × 4 KB overflow pages**) and decompresses in `~8 µs`, cutting cold random finalist I/O in half compared to 7-page `64 KiB` chunks.
   - **Automatic `RAW` fallback:** During chunk compression (`src/storage/lz4.zig`), if `comp_len >= raw_len - (raw_len / 32)` (`< 3.1%` savings, e.g., pre-compressed binary or high-entropy data), store `codec = .raw` so reads `memcpy` straight out with zero decompression overhead.
2. **Large vs. small blob packing (immutable committed chunks):**
   - **Empty blob (`length == 0`):** Canonical singleton (`chunk_count = 0`), zero `0x03` entries.
   - **Large blobs (`byte_length > CHUNK_SIZE / 2`, i.e. `> 16 KiB`):** Assigned `chunk_count` dedicated consecutive `chunk_id`s (`offset_in_first_chunk = 0`). The chunk holding any byte `pos` is `first_chunk_id + (pos / CHUNK_SIZE)` in $O(1)$ without scanning metadata. When unreferenced, all `chunk_count` chunks drop directly to `live_bytes = 0` and are deleted immediately.
   - **Small blobs (`1 .. 16 KiB`):** Packed together into a per-transaction `32 KiB` accumulator chunk so hundreds of small blobs share one compressed chunk and **never cross a chunk boundary** (`chunk_count = 1`, `offset_in_first_chunk = cursor`). Reading any small blob loads **at most one chunk**.
   - **Immutability rule:** Only new small blobs created *within the same committing transaction* pack together. Once a transaction commits, its chunks are sealed forever and never reopened by later transactions. Committed `chunk_id`s are therefore **100% immutable** (until rewritten under a new `chunk_id` by `blobs gc`).
3. **Avoiding B+Tree double-LZ4 and hot-cache pollution (`src/storage/btree.zig`):**
   - Because `BTree.prepareStoredValue` normally tries `lz4.compress` on values `> ~2 KB` and `BTree.readOverflowChain` fetches overflow pages via hot `bp.fetchPage`, `BTree` gains two lightweight settings enabled on `blobs_tree`:
     - `skip_overflow_lz4: bool = true` — avoids double-compressing `0x03` chunk payloads.
     - `cold_overflow_reads: bool = true` (or `getCold()`) — routes `0x03` overflow chain reads through `BufferPool.fetchPageCold` (`src/storage/buffer_pool.zig`), recycling `last_cold_frame` so reading large payloads never sweeps the Clock hand across hot graph pages.
4. **Lazy decompressed chunk cache:**
   - Allocated **lazily** on the first `text()`, `bytes()`, or `lattice_span_read()` call (`0 bytes` of RAM on databases or handles that do not read blobs).
   - Bounded to `min(8 MiB, buffer_pool_size / 8)` (minimum 2 chunks = `64 KiB` once active), keyed by immutable `chunk_id` with simple Clock/LRU eviction. Invalidated only when `blobs gc` or `checkpoint` deletes a `chunk_id`.

---

## Transactions, Logical WAL, and Space Reclamation

### Staging in `TxnOverlay` (`src/storage/database.zig`)
`BTree.insert` does not log to the WAL; LatticeDB stages transaction writes in `TxnOverlay`, logs logical `PayloadType` records at commit, syncs the WAL, and then applies mutations to the B+Trees.

`TxnOverlay` gains a `staged_blobs` structure:
- When `blob(bytes_or_str)` runs in a write transaction:
  1. Compute `hash = Blake3.hash(data)` and `is_text = (input_type == .string)`.
  2. Check `overlay.staged_blobs.get(.{ is_text, hash })`, then committed `BLOBS` (`0x01 || is_text || hash`). If found, return `Span{ .blob_id = existing_id, .offset = 0, .length = @intCast(data.len) }` with **zero** chunk compression work.
  3. Otherwise reserve the next monotonic `blob_id`, validate UTF-8 when `is_text == true`, keep the staged bytes in the transaction arena, and return the full `Span`.
- `subspan()`, `text()`, `bytes()`, and `byte_size()` inside the same transaction resolve against `overlay.staged_blobs` first and committed `BLOBS` second.
- If the transaction aborts, `overlay.deinit()` frees `staged_blobs` with zero disk or B+Tree cleanup.

### Commit Sequence & Logical WAL (`src/transaction/wal_payload.zig`, `src/storage/recovery.zig`)
At `commitTransaction`:
1. **Compute net reference deltas:** Diff `Span` values across `(stored_nodes, node_states)` and `(stored_edges, edge_states)` (walking nested `list_val` / `map_val`), aggregating `ref_deltas: AutoHashMap(u64, i64)` **once per `blob_id`**.
2. **Prune unreferenced staged blobs:** Any blob staged in this transaction whose `ref_delta <= 0` (created via `blob()`, never stored on a surviving node/edge) is dropped before chunking or WAL logging.
3. **Pack & compress surviving staged blobs:** Pack small staged blobs (`<= 16 KiB`) into `32 KiB` chunks and chunk large staged blobs, assigning concrete `chunk_id`s.
4. **Raise `min_reader_version`:** Before logging the first blob of a database, call `page_manager.raiseMinReaderVersionNow(ReaderReason.blobs)`.
5. **Log `PayloadType.blob_put = 0x0d`:** Prior to logging node/edge mutations in `logTxnOverlayForCommit`, log each newly created blob's metadata and pre-compressed chunks via `PayloadType.blob_put`. Records larger than one 4 KB WAL frame fragment automatically through `WalRecordType.large_fragment` (up to `64 MiB` per record in `src/storage/wal.zig`; blobs `> 32 MiB` emit multiple `blob_put_chunk` records so a single blob up to `4 GiB` never hits the 64 MiB single-record cap).
6. **Sync WAL (`tm.commit`) — the atomic commit point.**
7. **Apply to `BLOBS` and graph B+Trees:**
   - Insert new `0x01`, `0x02`, `0x03`, and updated `0x00` counter entries.
   - Apply aggregated `ref_deltas` once per touched `blob_id` in `0x02` (resurrecting from `0x04` if a queued zero-ref blob gained a positive refcount).
   - **Reclaim zero-ref blobs:**
     - **Fast path (`active_readers == 0`):** Immediately delete `0x01` and `0x02`, decrement `live_bytes` on touched `0x03` chunks, and delete any `0x03` chunk where `live_bytes == 0`.
     - **Snapshot-reader path (`active_readers > 0`):** Leave `0x01`/`0x02`/`0x03` readable for active snapshot readers (which may hold a `Span` copied into their `TxnOverlay` or still visible in `stored_nodes`) and insert `0x04 || commit_ts_be || blob_id_be`.
   - Drain any existing `0x04` entries with `release_ts < tm.oldestActiveReaderStartTs()`.

### Crash Recovery, Backup, and Replication
- **Crash recovery (`src/storage/recovery.zig`):** Replays `blob_put` records idempotently (skipping if `0x02 || blob_id` already exists with matching `blake3_hash`) and updates `ref_count` deltas deterministically as replayed `node_insert` / `node_update` / `node_delete` / `edge_*` records are applied against pre-replay tree state. Once WAL recovery completes on `Database.open` (before external readers exist), any leftover `0x04` removal queue entries are drained immediately.
- **Backup & WAL replication (`src/storage/replicate.zig`):** Because `BLOBS` lives in the main `.ltdb` page space and logs `blob_put` frames in the standard WAL, `Database.backup`, `serialize()`, snapshot delta sync (`LSM1`/`LSD1`), and continuous WAL replication carry blobs with **zero changes**.
- **Encryption-at-rest (`src/storage/encrypted_vfs.zig`):** `EncryptedVfs` encrypts every 4 KB page of `.ltdb`, `-wal`, and `-journal` with `XChaCha20-Poly1305` (`LENC`) *after* `0x03` LZ4 chunk compression.

### Chunk Compaction (`lattice blobs gc`) & Integrity Audit (`lattice check`)
- **`lattice blobs gc` / `lattice_blobs_gc(db)`:** Scans `0x03` packed chunks where `0 < live_bytes < raw_length / 2`, repacks the surviving blobs (`0x02` entries pointing into those chunks) into fresh `chunk_id`s, updates only `0x02` and `0x03` (never rewriting node or edge records!), and deletes the fragmented old chunks once `active_readers == 0`. Checkpoints also opportunistically compact a bounded batch of `< 25%` live chunks so long-running processes do not silently accumulate dead space.
- **`lattice check`:** Walks every node and edge record, tallies exact `Span` references per `blob_id`, verifies `offset + length <= byte_length`, verifies `0x01 <-> 0x02` hash bijection, verifies `0x03` `live_bytes` sums, and optionally verifies `BLAKE3` hashes of decompressed blobs.

### Copy-on-Write Branching (`fork`, `diffFrom`, `mergeFork`) & `forget_closure`
- **`Database.fork()` (`src/storage/database.zig`):** Records `fork_horizon_blob_id` alongside `fork_horizon_node_id` and `fork_horizon_edge_id`.
- **`diffFrom()` (`src/graph/diff.zig`):** Two spans with `blob_id < fork_horizon_blob_id` in both handles compare by `(blob_id, offset, length)` in $O(1)$; if either `blob_id >= fork_horizon_blob_id`, compare `(blake3_hash, offset, length)` via `0x02` metadata without decompressing chunks.
- **`mergeFork()` (`src/graph/diff.zig`):** Before writing a `Span` property (or nested list/map containing spans) from `fork_db` into `target_db`, if `span.blob_id >= fork_horizon_blob_id` (or is absent in `target_db`), look up `BlobMeta` in `fork_db`, check `0x01 || blake3_hash` in `target_db`, copy/intern the blob bytes if missing, and remap `span.blob_id` to `target_db`'s `blob_id` (`offset` and `length` remain identical).
- **`forget_closure`:** Cascading provenance deletion removes affected nodes and edges through the standard transactional path, decrementing blob reference counts and deleting/compacting unreferenced chunks so forgotten content is physically reclaimed.

---

## Query Language, Search, and API Surface

### Cypher Functions

| Function | Signature | Loads Chunks? | Behavior |
| :--- | :--- | :--- | :--- |
| `blob` | `blob(value: String \| Bytes) -> Span` | No (writes) | Stores `value` (deduplicated by `BLAKE3-256`) and returns a full-range `Span` (`offset = 0, length = len`). Valid in write clauses (`CREATE`, `SET`, `MERGE`). |
| `subspan` | `subspan(s: Span, offset: Int, length: Int) -> Span` | At most 2 boundary bytes (`is_text == 1` only) | Returns `Span{ s.blob_id, s.offset + offset, length }`. Errors on negative/out-of-bounds range or split UTF-8 codepoint (`is_text == 1`). |
| `byte_size` | `byte_size(s: Span) -> Int` | No | Returns `s.length` directly from the 16-byte span descriptor. |
| `text` | `text(s: Span) -> String` | Yes (touched chunks) | Materializes the UTF-8 string slice (fast-paths `is_text == 1`; validates UTF-8 on read for binary spans and errors if invalid). |
| `bytes` | `bytes(s: Span) -> Bytes` | Yes (touched chunks) | Materializes the raw byte slice for any span (UTF-8 or binary). |

*(Null propagation: passing `null` to any of the five functions returns `null`, matching standard Cypher scalar function semantics.)*

#### Single-Pass Parent + Subspan Ingestion Idiom
```cypher
CREATE (d:Document {path: $path, content: blob($raw_text)})
WITH d
UNWIND $chunks AS c
CREATE (d)-[:HAS_CHUNK {ordinal: c.idx}]->(:Chunk {
  key: c.key,
  kind: c.kind,
  body: subspan(d.content, c.offset, c.length)
})
```

#### Filtered Traversal With Late Finalist Materialization
```cypher
MATCH (a:Chunk {key: $anchor})-[:LINKS_TO*1..2]->(c:Chunk)
WHERE c.kind = 'claim'
RETURN c.key, byte_size(c.body) AS bytes, text(c.body) AS snippet
ORDER BY c.key
LIMIT 20
```
`Sort` and `Limit` execute before `planReturn`, so `text(c.body)` decompresses chunks for at most 20 rows regardless of how many thousands of `:Chunk` nodes the traversal filters. Ranged preview of a multi-megabyte blob in Cypher requires no extra syntax: `text(subspan(d.content, 0, 4096))` loads only chunk 0.

#### Explicit-Only Boundary Rules
- String predicates and operators (`CONTAINS`, `STARTS WITH`, `ENDS WITH`, `=~`, `+`, `toLower`, `substring`) reject `Span` operands with a clear error naming `text()` (e.g., `"CONTAINS expects a STRING, got SPAN; wrap with text(...) to scan content explicitly"`), keeping full-content scans visible in the query text.
- `RETURN n.body`, `properties(n)`, `GraphDiff` JSON (`{ "$span": { "blob_id": ..., "offset": ..., "length": ... } }`), and changefeed events emit the `Span` descriptor, never implicit megabytes of text.

### Full-Text Search (`@@`) and Vectors Over Spans
- **Declared FTS indexes (`createNodeFtsIndex` / `createEdgeFtsIndex`):** Accept properties holding either `STRING` or text `Span` values (`ftsTextOf` resolves `.span_val` when `is_text == 1`; binary `is_text == 0` spans are skipped like `BYTES`).
  - **Write-time indexing, zero-load querying:** `indexDocument` reads the span's text once when indexed. `WHERE c.body @@ $query` runs purely against the BM25 dictionary, postings, and doc-length trees without touching `BLOBS`.
  - **Zero-read & moved-span update shortcuts (`ftsReplaceDocument`):**
    1. If `old_span == new_span` (e.g., updating `c.flag` or labels other than the FTS scope), skip FTS maintenance with **zero** `BLOBS` lookups.
    2. If `old_span.blob_id != new_span.blob_id` and `old_span.length != new_span.length`, skip reading `old_span` (`removeDocument` uses `ReverseIndex`, so old text is unnecessary) and index only `new_span`.
    3. If `old_span.blob_id != new_span.blob_id` and `old_span.length == new_span.length` (e.g., an edit shifted an unchanged section/function to a new offset in a new parent blob), compare `old` and `new` text slices and skip BM25 posting updates when identical.
  - **Highlighting (`fts_highlight`):** Loads span text only for the final projected result rows.
  - **Granularity:** Declare FTS indexes on leaf spans (`Chunk`, `Section`, `Message`, `Step`, `Symbol`), not multi-megabyte container blobs, keeping per-document unique term lists within `ReverseIndex`'s `32 KiB` fast-deletion cap (`src/fts/reverse_index.zig`).
- **Vectors (`HNSW`):** Remain attached to the owning entity node (global or label-scoped vector index). Pairing a `Span` property with a `blake3` or slice digest lets callers skip re-embedding unchanged spans across incremental re-imports.

### C API (`include/lattice.h`), `LPR1`, and Language Bindings
Per `AGENTS.md`, C API additions and all 8 language bindings (`bindings/python`, `bindings/typescript`, `bindings/rust`, `bindings/go`, `bindings/java`, `bindings/swift`, `bindings/dotnet`, `bindings/wasm`) update in lockstep:

1. **`lattice_value_type` & `lattice_value` (`sizeof(lattice_value) == 24` preserved):**
   ```c
   LATTICE_VALUE_SPAN = 9

   typedef struct {
       uint64_t blob_id;
       uint32_t offset;
       uint32_t length;
   } lattice_span;
   /* Added as `lattice_span span_val;` (16 bytes) inside `union lattice_value.data`. */
   ```
2. **`LPR1` packed binary result wire format (`src/api/c_api.zig`):**
   Tag `9` (`LATTICE_VALUE_SPAN`) followed by `blob_id (u64 LE) || offset (u32 LE) || length (u32 LE)` (`17 bytes` total).
3. **Direct & streaming C functions:**
   ```c
   /* Store bytes or UTF-8 text as a deduplicated blob inside `txn` and return its full span. */
   lattice_error lattice_blob_put(
       lattice_txn* txn,
       const uint8_t* data,
       size_t len,
       bool is_text,
       lattice_span* span_out
   );

   /* Read `[slice_offset .. slice_offset + max_len)` within `span` into `buf_out` without
    * materializing the entire blob. Pass `txn = NULL` for a committed snapshot read. */
   lattice_error lattice_span_read(
       lattice_database* db,
       lattice_txn* txn,
       lattice_span span,
       uint32_t slice_offset,
       uint32_t max_len,
       uint8_t* buf_out,
       size_t* bytes_read_out,
       bool* is_text_out
   );

   /* Repack fragmented (<50% live) packed blob chunks without touching node/edge records. */
   lattice_error lattice_blobs_gc(
       lattice_database* db,
       uint64_t* chunks_compacted_out,
       uint64_t* bytes_reclaimed_out
   );
   ```

---

## Generic Workload Schemas

Every workload below uses the exact same `Span` value type; only the user's graph schema varies:

| Workload | Blob Holds | `Span` Properties On | Primary Win |
| :--- | :--- | :--- | :--- |
| **Documents & RAG** | Extracted document / transcript | `Document.content`, overlapping `Section.body` / `Chunk.body` | Overlap (`20%`) and re-chunking experiments write 17-byte spans instead of duplicating text (`3.5×` smaller file) |
| **Agent Traces & Memory** (e.g. Quipu) | System prompts, tool schemas, huge tool stdout/DOM dumps | `Run`, `Step.prompt`, `ToolCall.output` (or `List<Span>` for streamed chunks) | 100K turns sharing a 20 KB prompt store 1 copy (`5.9×` smaller); multi-MB tool outputs never evict entity memory hops |
| **Data & Training Lineage** | Raw source artifact, normalized sample | `Artifact.raw`, `Fact.excerpt`, `Sample.payload` | Trace provenance across dataset versions via edges without loading sample payloads |
| **Messages & Archives** | Message body, binary attachment | `Message.body`, `Attachment.data` | Forwarded attachments and repeated templates deduplicate automatically via `BLAKE3-256` |
| **Code & Versioned Repositories** | Source file snapshot | `File.content`, `Symbol.body`, or `SymbolVersion.body` (`:Current` label) | Graph traversal and metadata updates run `3×–177×` faster; `REMOVE v:Current` automatically drops old versions from scoped FTS and vector indexes |

*(Built-in directory indexer integration: `src/graph/indexer.zig` (`lattice index`) already indexes Markdown vaults, plain text, configs, and source files into `(:Document)-[:HAS_SECTION]->(:Section)` and `(:Symbol)`, making it an immediate built-in consumer across all document types.)*

---

## Rollout Plan

1. **Phase 1 — Variant A vs. B Go/No-Go Benchmark (Done):**
   - Implemented in `tests/benchmark/span_blob_benchmark.zig` (`zig build span-benchmark`); validated constrained-cache traversal invariance (`0.56–0.60 ms` p95, `2.45×–4.10×`), metadata commit speedups (`13×–177.5×`), reader RAM savings (`27.4×`), WAL throughput (`62–137 MB/s`), and single-node `Span` superiority over split `:Payload` nodes.
2. **Phase 2 — Core Storage, `Span` Value Type & Cypher Functions:**
   - Add `Span` (`tag = 9`) to `PropertyValue`/`ResultValue`, `blobs_root_page` + `ReaderReason.blobs` to `FileHeader`, `BLOBS` B+Tree + `32 KiB` LZ4/RAW chunking + cold reads + lazy chunk cache, `TxnOverlay` staging + `PayloadType.blob_put` WAL/recovery, `blob()`/`subspan()`/`byte_size()`/`text()`/`bytes()`, `lattice blobs gc`, `lattice check` refcount audit, and `fork`/`diffFrom`/`mergeFork`/`forget_closure` support.
   - Add **Variant C** (`16 / 32 / 64 KiB` chunk sweep) to `zig build span-benchmark` and verify Variant C beats or matches Variant B on traversal/writes while beating Variant A on FTS/Vector top-20 and shrinking shared/deduplicated files by `>= 2×`.
3. **Phase 3 — Full-Text Search Over Spans & Lockstep 8-SDK Bindings:**
   - Enable `createNodeFtsIndex` / `createEdgeFtsIndex` + `fts_highlight` over UTF-8 `Span` properties (with zero-read and moved-span shortcuts).
   - Expose `LATTICE_VALUE_SPAN`, `LPR1` tag `9`, `lattice_blob_put`, `lattice_span_read`, and `lattice_blobs_gc` across C, Python, TypeScript, Rust, Go, Java, Swift, .NET, WASM, CLI, Studio, and MCP.
4. **Phase 4 — Built-In `lattice index` Upgrade & End-to-End Workloads:**
   - Upgrade `src/graph/indexer.zig` (`lattice index`) to store `Document.content` as `blob()` and `Section` / `Symbol` slices as `subspan()` across Markdown, docs, and source trees.
   - Add end-to-end integration workloads (overlapping RAG re-chunking, high-dedup agent trace ingestion, and `:Current` versioned graph history).

### Crash & Concurrency Verification Matrix (Before Release)
- Fault-inject (`FaultVfs`) crashes at every WAL frame (`blob_put`, `large_fragment`, `txn_commit`) and journal flush step; verify on reopen that `lattice check` reports zero refcount, hash, or `live_bytes` mismatches.
- Decrement a blob's `ref_count` to `0` while an older snapshot reader transaction holds a `Span` to it; verify `text(span)` succeeds through the reader and the chunk is reclaimed only after the reader closes.
- Re-insert identical bytes (`BLAKE3` match) while their `blob_id` sits at `ref_count == 0` in the `0x04` removal queue; verify clean resurrection without duplicate chunks or premature deletion.
- Fork a database (`db.fork()`), write overlapping and distinct blobs on both parent and fork, run `parent.mergeFork(fork)`, and pass `lattice check`.
- Replicate WAL frames (`replicate.zig`) to a follower and verify every blob digest and `Span` slice matches byte-for-byte.
