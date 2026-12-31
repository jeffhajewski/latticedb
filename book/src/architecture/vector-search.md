# Vector Search

## Overview

Lattice provides approximate nearest neighbor (ANN) search using the HNSW (Hierarchical Navigable Small World) algorithm. This enables semantic search over high-dimensional embedding vectors—a core requirement for AI/RAG applications.

<img class="diagram" src="../assets/diagrams/vector-search-stack.svg"
     alt="The vector search stack: an optional EmbeddingClient or hash_embed helper produces float32 vectors, which the caller passes to the HnswIndex. The index persists into three structures backed by the buffer pool: VectorStorage pages holding the vectors, connection-pool pages holding each node's neighbour lists, and the hnsw_node_tree B+Tree registry, which is saved at every flush and checkpoint and loaded or rebuilt on open">

## Embedding Generation

Lattice uses a **bring your own embeddings** approach by default. You can:

1. Generate embeddings externally and pass them directly
2. Use the optional `EmbeddingClient` to call HTTP embedding APIs

### Option 1: Bring Your Own Embeddings

```zig
// You generate embeddings however you want
const embedding: []const f32 = your_embedding_function("Hello world");

// Insert directly into HNSW index
try hnsw_index.insert(doc_id, embedding);
```

### Option 2: HTTP Embedding Client

The `EmbeddingClient` calls external HTTP endpoints to generate embeddings. It's **disabled by default**—you must explicitly create and configure it.

```zig
const lattice = @import("lattice");

// Ollama (local) - simplest config
var client = lattice.EmbeddingClient.init(allocator, .{
    .endpoint = "http://localhost:11434/api/embeddings",
});
defer client.deinit();

// Generate embedding
const vector = try client.embed("Hello, world!");
defer allocator.free(vector);
```

#### Configuration Options

```zig
const config = lattice.EmbeddingConfig{
    // Required: HTTP endpoint URL
    .endpoint = "http://localhost:11434/api/embeddings",

    // Model name (default: "nomic-embed-text")
    .model = "nomic-embed-text",

    // API format: .ollama (default) or .openai
    .api_format = .ollama,

    // Optional API key for authenticated endpoints
    .api_key = null,

    // Request timeout in milliseconds (default: 30000).
    // Not currently enforced: the client does not read this field.
    .timeout_ms = 30_000,
};
```

#### Supported API Formats

| Format | Request | Response |
|--------|---------|----------|
| `.ollama` | `{"model": "...", "prompt": "..."}` | `{"embedding": [...]}` |
| `.openai` | `{"model": "...", "input": "..."}` | `{"data": [{"embedding": [...]}]}` |

#### Examples

**Ollama (local)**
```zig
var client = EmbeddingClient.init(allocator, .{
    .endpoint = "http://localhost:11434/api/embeddings",
    .model = "nomic-embed-text",
});
```

**OpenAI**
```zig
var client = EmbeddingClient.init(allocator, .{
    .endpoint = "https://api.openai.com/v1/embeddings",
    .model = "text-embedding-3-small",
    .api_format = .openai,
    .api_key = "sk-...",
});
```

**Local OpenAI-compatible (llama.cpp, vLLM, etc.)**
```zig
var client = EmbeddingClient.init(allocator, .{
    .endpoint = "http://localhost:8080/v1/embeddings",
    .model = "local-model",
    .api_format = .openai,
});
```

## HNSW Index

HNSW (Hierarchical Navigable Small World) is a graph-based algorithm for approximate nearest neighbor search. It achieves O(log n) search complexity with high recall.

### How HNSW Works

<img class="diagram" src="../assets/diagrams/hnsw-layers.svg"
     alt="An HNSW index drawn as three horizontal layers. Layer 2 holds only nodes A and D with a single long-range link, layer 1 holds A through E, and layer 0 holds every vector densely connected. Dashed lines show the descent from each layer to the one below">

- Upper layers have exponentially fewer nodes (sparse)
- Search starts at top layer, greedily descends
- Layer 0 uses beam search for final candidates
- Each node maintains bidirectional connections to neighbors

### Configuration

```zig
const config = lattice.HnswConfig{
    .dimensions = 384,         // Required: vector length (1-4096)
    .m = 16,                   // Connections per node (layers 1+)
    .m_max0 = 32,              // Connections at layer 0
    .ef_construction = 200,    // Search width during insert
    .ef_search = 64,           // Search width during query
    .ml = 0.0,                 // Level multiplier (0 derives 1 / ln(M) ≈ 0.3607)
    .metric = .cosine,         // Distance metric
};
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `dimensions` | none (required) | Vector length, 1 to 4096 |
| `m` | 16 | Max connections per node on layers 1+ (higher = better recall, more memory) |
| `m_max0` | 32 | Max connections at layer 0 (typically 2×m) |
| `ef_construction` | 200 | Beam width during insert (higher = better graph quality) |
| `ef_search` | 64 | Beam width during search (higher = better recall, slower) |
| `ml` | `0.0` (`1/ln M` ≈ 0.3607) | Level multiplier (`0` derives `1/ln M`); a new node's top layer is `floor(-ln(U) × ml)` |
| `metric` | `.cosine` | Distance metric: `.euclidean`, `.cosine`, `.inner_product` |

With the default `ml = 1/ln M` (derived automatically when `ml = 0.0`), at
`M = 16` (`ml ≈ 0.3607`) about 1/16 (6.25%) of vectors reach layer 1 or higher,
1/256 reach layer 2, and so on, matching the HNSW paper's recommendation and
keeping upper layers compact and fast to descend.

`m` and `m_max0` are capped at 64: neighbour lists are read into fixed 64-entry
buffers during insert and search, so `init` lowers a larger value to 64. With
`m_max0 = 2 × m`, that makes 32 the largest `m` that keeps the usual ratio.

**What a database lets you choose.** A database builds its index from its
configuration when the index is created: `dimensions`, `metric`, `m` (2 to 32,
with `m_max0 = 2 × m`), `ef_construction` (1 to 4096), and `quantization`
(`sq8`, `sq4`, `bq1`, or `f32`), defaulting to cosine, 16, 32, 200, and `sq8`.
In Zig these are `DatabaseConfig.vector_dimensions`, `vector_metric`,
`vector_m`, `vector_ef_construction`, and `vector_quantization`; the C API's
`lattice_open_options_v6` (`lattice_open_v6` / `lattice_open_encrypted_v6`),
the language bindings, and `lattice create`
(`--vector-metric=cosine|euclidean|dot_product`, `--vector-m`,
`--vector-ef-construction`, `--vector-quantization=sq8|sq4|bq1|f32`) pass the
same values. Binary quantization (`bq1`) requires `dimensions >= 1024` and is
rejected with `InvalidArgument` (`LATTICE_ERROR_INVALID_ARG`) on smaller
embeddings.

The file's header records all six from the moment the index exists, and every
later open builds the index from what the file records, whatever the options say,
so a database with vectors opens, and recovers its log, without being told its
dimensions or quantization tier. An option that contradicts the file (a
different dimension count, metric, `m`, `ef_construction`, or `quantization`)
is refused with `VectorConfigMismatch` (`LATTICE_ERROR_CONFIG_MISMATCH`) before
anything is read, rather than reading the pages with the wrong layout. None of
them can be changed afterwards: `m` and `quantization` decide the layout of the
index's pages and the metric what its distances mean. Creating a non-default
`sq4`, `bq1`, or `f32` index raises `min_reader_version` to 6 with the
`vector_quantization` (`0x100`) reason bit, while default `sq8` indexes keep
format-5 reader compatibility untouched.

A file written by 0.16.0 has no such record. Its index can only be the one 0.16.0
built (cosine, 16, 32, 200), so the dimension count is read from its first vector
page, and the record is written at the first read-write open. An index whose metric
is not cosine, or whose `m` is not 16, marks the file as needing a newer reader,
and 0.16.0 refuses to open it.

The one setting exposed per query is `ef_search`, as the `ef_search` argument of
`lattice_vector_search` / `lattice_vector_search_index` (0 means the default of
64) and the equivalent binding parameters.

### Scoped Per-`(Label, property)` Vector Indexes

In addition to the optional database-wide `embedding` index, a format-5 database
can declare any number of scoped node vector indexes on `(label, property)`
pairs (`Database.createNodeVectorIndex` / `lattice_node_vector_index_create`).

Each scoped index is persisted in `VectorCatalog` (`VDEF` records in the catalog
B+Tree, guarded by the `scoped_vector_indexes` minimum-reader reason) with its
own independent:
- `dimensions` (`1..4096`), `metric` (`cosine`, `euclidean`, `dot_product`), `m`
  (`2..32`), `ef_construction` (`1..4096`), and `quantization` (`sq8`, `sq4`,
  `bq1` for `dimensions >= 1024`, or `f32`)
- Hot quantized traversal tier (`VSQ8`, `VSQ4`, or `VSB1`, omitted when `f32`
  is chosen) paired with cold exact `f32` pages and `HnswIndex` B+Tree /
  connection-pool pages (`lattice_node_vector_index_create_with_options`)

Nodes can carry multiple embeddings simultaneously (for example `Doc.title_vec`
and `Doc.body_vec`), mutated either through Cypher (`CREATE`, `MERGE`, `SET`,
`REMOVE`) or transactional `set_vector(node_id, property, vector)`. On crash
recovery, committed WAL mutations rebuild every affected scoped HNSW tier
deterministically, and `lattice check` verifies the SQ8 and exact `f32` tiers of
each declared scoped index.

### API Usage

```zig
const lattice = @import("lattice");

// `buffer_pool` is a *lattice.BufferPool set up by the caller.

// Initialize vector storage (pages are owned by the buffer pool; no deinit)
var vector_storage = try lattice.VectorStorage.init(allocator, buffer_pool, 384);

// Initialize HNSW index
var hnsw = lattice.HnswIndex.init(allocator, buffer_pool, &vector_storage, .{
    .dimensions = 384,
    .metric = .cosine,
    .ef_search = 100,
});
defer hnsw.deinit();

// Insert vectors
try hnsw.insert(1, embedding1);
try hnsw.insert(2, embedding2);
try hnsw.insert(3, embedding3);

// Search for 10 nearest neighbors
const results = try hnsw.search(query_vector, 10, null);
defer hnsw.freeResults(results);

for (results) |result| {
    std.debug.print("ID: {}, Distance: {d:.4}\n", .{ result.node_id, result.distance });
}
```

`search(query, k, ef_override)` returns up to `k` results ordered by
distance; pass a value for `ef_override` to change the beam width for one
query. The beam is never narrower than `k`: the search uses `max(ef, k)`
(capped at 65535), so asking for more neighbours than `ef_search` still returns
`k` of them.

The index itself accepts any `f32` values, so that recovery can replay a log
written by an older release. The database rejects a vector with a NaN or
infinite component, whether stored or used as a query, with `InvalidArgument`
(`LATTICE_ERROR_INVALID_ARG` through the C API): such a value makes every
distance to it NaN or infinite and breaks the ordering the search relies on.

`insert` and `remove` are all or nothing. Every neighbour-list write records the
list's previous contents, and a failure part way (out of memory, a full buffer
pool, an I/O error) puts the lists, the node map entry, the entry point, the top
layer and the vector count back as they were.

### Distance Metrics

| Metric | Formula | Best For |
|--------|---------|----------|
| `.euclidean` | √Σ(aᵢ - bᵢ)² | General purpose |
| `.cosine` | 1 - (a·b)/(‖a‖‖b‖) | Text embeddings (normalized) |
| `.inner_product` | -Σ(aᵢ × bᵢ) | When vectors are pre-normalized |

Everywhere outside the index itself the third metric is called `dot_product`:
`DatabaseConfig.vector_metric = .dot_product`, `--vector-metric=dot_product`,
`lattice info`, `LATTICE_VECTOR_METRIC_DOT_PRODUCT`, and the bindings' `"dot_product"`,
`VectorMetricDotProduct` and `DOT_PRODUCT`. The HNSW index's own `DistanceMetric` keeps
the name `.inner_product` it had in 0.16.0. Smaller is nearer under all three, so
the inner product is negated, and its distances can be negative. For text
embeddings from most models (OpenAI, Cohere, etc.), use `.cosine`.

A database's search, Cypher's `<=>` (including `<=>` between two literal lists),
and the scoring of vectors a transaction has set but not yet committed all use the
metric the file records; a database without a vector index measures `<=>` with
cosine. Under `.euclidean` and `.inner_product` vectors are stored and read back as
given.

With `.cosine`, the index normalizes each vector before storing it and
normalizes each query, then computes the distance as `1 - a·b`. The index's
copy of a vector is therefore its unit-length version, and it is the only copy
the file keeps: a committed vector reads back normalised (`n.embedding` in
Cypher, `getNodeVectorInTxn` in Zig). A vector a transaction has set but not yet
committed is scored the same way, normalised on both sides, so it ranks among
committed results on the same scale.

## Vector Storage

Vectors are stored in pages managed by the buffer pool, separate from the HNSW graph structure.

Vector pages use a 4096-byte layout. Each starts with the common 8-byte page
header, followed by a 16-byte vector header (all integers little-endian):

| Offset | Size | Field |
|--------|------|-------|
| 0–7 | 8 B | Common page header: `page_type` = `0x04` (`vector_data`), flags, reserved, checksum |
| 8–9 | 2 B | `dimensions: u16` |
| 10–11 | 2 B | `vector_count: u16` — records on this page |
| 12–15 | 4 B | `bytes_per_vector: u32` — record size |
| 16–19 | 4 B | `next_page: u32` — next vector page in the chain (0 if none) |
| 20–23 | 4 B | Layout marker: `0` = inline, `0x564F4631` (`"VOF1"`) = overflow |
| 24 → | variable | Records |

Vectors up to 4096 dimensions are supported. Vectors that fit in one page use
the inline layout: each record is `[vector_id: u64][f32 × dimensions]`, and a
page holds `(4096 - 24) / (8 + 4 × dimensions)` of them. That covers up to 1016
dimensions. Larger embeddings use a compact head record in the vector page:

```
[vector_id: u64][first_overflow_page: u32][reserved: u32]
```

The f32 payload is stored across linked overflow pages (page type `overflow`),
each with an 8-byte `[next_page: u32][bytes_used: u32]` header after the common
header, leaving room for 1020 floats per page. Common embedding sizes such as
1536, 3072, and 4096 dimensions therefore persist normally; they just span
multiple pages.

Vectors per page depends on dimensions:
- 384-dim (1544-byte record): 2 vectors/page
- 768-dim (3080-byte record): 1 vector/page
- 1536-dim (6144 bytes): head record plus 2 overflow pages
- 3072-dim (12288 bytes): head record plus 4 overflow pages
- 4096-dim (16384 bytes): head record plus 5 overflow pages

The graph itself is stored apart from the vectors:

- **Neighbour lists** live in connection-pool pages (page type `hnsw_layer`).
  Nodes are grouped by their top layer, and each group's pages hold fixed-size
  slots with room for `m_max0` neighbours at layer 0 and `m` at each layer above.
- **The node registry** maps each vector ID to its top layer, its vector
  location and its connection slot. It is kept in memory while the database is
  open and written to a dedicated B+Tree (`hnsw_node_tree`), keyed by the
  vector ID in the file's id key order (big-endian in a file created in format
  5, little-endian before; see [Graph Storage](./graph-storage.md#id-key-order)),
  together with the entry point and layer count under the all-`0xFF` key,
  before every flush of the buffer pool: at each
  checkpoint, at `sync` and close, and at the early flushes a large transaction
  triggers. So the file never holds vector pages newer than the registry that
  describes them. A save writes only the entries added, changed or removed since
  the last one (the whole registry after a rebuild). On open the registry is
  loaded from that tree and validated; if the tree is missing or fails
  validation, the index is rebuilt from the stored vectors. The old graph's
  connection pages are freed first and the rebuilt graph reuses them, so a rebuild
  does not grow the file.
- **Free vector records** are kept in an in-memory list, built by one walk of the
  vector page chain the first time a store needs it, so storing a vector reuses
  a deleted record without scanning the chain.

### Multi-Tier Hot Quantization (`SQ8`, `SQ4`, `BQ1`) and Exact `f32` Cold Tier

LatticeDB separates the compact **hot traversal tier** kept in the buffer pool during HNSW graph walks from the **cold exact `f32` tier** left untouched on disk until final candidate rescoring. You can choose among four modes per database or per scoped `(Label, property)` vector index:

| Mode | Bits / Dim | Hot Layout Marker | Public Dimension Range | Hot Record Size (`D` dims) | Stage-2 Exact `f32` Rescoring |
|------|------------|-------------------|------------------------|----------------------------|-------------------------------|
| **`sq8` (default)** | 8-bit (`u8`) | `VSQ8` (`0x5653_5138`) | `1..3960` (falls back to `f32` above `3960`) | `24 + align4(D)` B | Analytical lower-bound pruning via `fetchPageCold` |
| **`sq4` (opt-in)** | 4-bit nibble | `VSQ4` (`0x5653_5134`) | `1..4096` | `24 + align4(ceil(D/2))` B | Analytical lower-bound pruning via `fetchPageCold` |
| **`bq1` (opt-in)** | 1-bit (`u64` words) | `VSB1` (`0x5653_4231`) | **`1024..4096` only** | `24 + 8 × ceil(D/64)` B | `1.5× ef` oversampled beam + top-`max(4k, 48)` `fetchPageCold` |
| **`f32` (opt-in)** | 32-bit float | None (single-tier) | `1..4096` | `8 + 4D` B (or `VOF1` overflow `> 1016-D`) | Direct exact `f32` distance on every hop |

#### How Each Hot Tier Works

1. **`SQ8` (Default 8-bit affine scalar quantization):**
   Stores per-vector `u8` codes (`0..255`) alongside a 16-byte `Sq8Meta` header (`offset: f32`, `scale: f32`, `l2_err: f32`, `flags: u32`). During HNSW search, 4 neighbors are scored simultaneously in SIMD (`sq8DistanceBatch4`), and Stage 2 computes a strict triangle-inequality lower bound `d_lower` from `l2_err`. Exact `f32` pages are read through `BufferPool.fetchPageCold` (recycling one scratch frame without sweeping the Clock eviction hand) **only** while `d_lower <= kth_exact_distance`.
2. **`SQ4` (Hadamard-rotated 4-bit packed nibbles):**
   Before quantizing to 16 nibble levels (`0..15`, two coordinates per byte), LatticeDB rotates the vector in place using a deterministic, zero-training base-4 block Walsh-Hadamard + Rademacher transform (`B ∈ {64, 16, 4, 1}`, exact power-of-two IEEE-754 scales `0.125, 0.25, 0.5, 1.0`). Because the transform is strictly orthogonal (`RᵀR = I`), inner products and L2 distances are preserved identically while high-kurtosis Transformer "rogue outlier dimensions" are spread evenly across all coordinates instead of crushing 4-bit dynamic range. At query time, the rotated query is split once into `q_even` and `q_odd` slices so `dotSq4F32Batch4` scores packed bytes with bitwise mask/shift SIMD and zero byte-shuffle instructions.
3. **`BQ1` (Hadamard-rotated 1-bit codes + 8-bit bit-sliced query `@popCount`, `dimensions >= 1024`):**
   Applies the same zero-training base-4 Walsh-Hadamard rotation, thresholds at the rotated coordinate mean, and stores optimal 2-level least-squares centroids `(offset = c₀, scale = c₁ - c₀)` plus `popcount << 1` in `Sq8Meta`. Rather than binarizing the query (symmetric 1×1 Hamming), `PreparedHotQuery` bit-slices the rotated query into **eight 64-bit bit-planes (`[8][64]u64`)**, retaining full 8-bit query coordinate weights while scoring 4 database vectors at a time using hardware 64-bit `AND` + `@popCount`. Because 1-bit L2 bounds are too wide for branch-and-bound pruning, `BQ1` widens the hot 1-bit beam by `1.5×` (minimum `4k`) and cold-rescores the top `max(4k, 48)` finalists against exact `f32` pages.

Older Format-5 databases without a hot quantized chain continue to search directly over `f32`, and `lattice compact` populates the hot tier automatically online. `lattice check` verifies both tiers (`f32`/`VOF1` chains, `VSQ8`/`VSQ4`/`VSB1` headers and `Sq8Meta` invariants, cross-chain cycle absence, live-ID parity, and HNSW node count parity).

#### Configuring Quantization Across CLI and SDKs

**CLI**
```bash
lattice create --path=kb.ltdb --enable-vector --vector-dims=1536 --vector-quantization=sq4
lattice create --path=big.ltdb --enable-vector --vector-dims=1536 --vector-quantization=bq1
```

**Python**
```python
with Database("kb.ltdb", create=True, enable_vector=True,
              vector_dimensions=1536, vector_quantization="sq4") as db:
    db.create_vector_index("Chunk", "vec1024", dimensions=1024, quantization="bq1")
```

**TypeScript**
```typescript
const db = new Database("kb.ltdb", {
  create: true,
  enableVector: true,
  vectorDimensions: 1536,
  vectorQuantization: "sq4",
});
await db.open();
await db.createVectorIndex("Chunk", "vec1024", { dimensions: 1024, quantization: "bq1" });
```

### Empirical Quantization Evaluation (`zig build vector-quantization-benchmark`)

All tables below come from [vector_quantization_benchmark.zig](../../../../tests/benchmark/vector_quantization_benchmark.zig) (`ReleaseFast`, Apple Silicon NVMe, `M = 16`, `ef_construction = 128`, `k = 10`, cosine metric, exact brute-force ground truth).

#### 1. Hot-Tier Packing Density and Active RAM Footprint (`10,000` vectors)

| Dimensions | Common Models | `f32` (Vecs/Pg · Hot MiB) | `SQ8` (Vecs/Pg · Hot MiB) | `SQ4` (Vecs/Pg · Hot MiB) | `BQ1` (Vecs/Pg · Hot MiB) |
|-----------:|---------------|--------------------------:|--------------------------:|--------------------------:|--------------------------:|
| **384-D** | `bge-small`, `MiniLM` | `2 / pg` · `19.53 MiB` | **`9 / pg` · `4.34 MiB`** (`4.5×`) | `18 / pg` · `2.17 MiB` (`9.0×`) | *Gated (`< 1024-D`)* |
| **768-D** | `bge-base`, `nomic-embed` | `1 / pg` · `39.06 MiB` | **`5 / pg` · `7.81 MiB`** (`5.0×`) | `9 / pg` · `4.34 MiB` (`9.0×`) | *Gated (`< 1024-D`)* |
| **1024-D** | `bge-large`, `voyage-3` | `overflow` · `78.28 MiB` | **`3 / pg` · `13.02 MiB`** (`6.0×`) | `7 / pg` · `5.58 MiB` (`14.0×`) | **`26 / pg` · `1.50 MiB` (`52.2×`)** |
| **1536-D** | `text-embedding-3-small` | `overflow` · `78.28 MiB` | **`2 / pg` · `19.53 MiB`** (`4.0×`) | `5 / pg` · `7.81 MiB` (`10.0×`) | **`18 / pg` · `2.17 MiB` (`36.1×`)** |

Above `1,016` dimensions, raw `f32` vectors exceed a single 4 KB page and spill into `VOF1` overflow page chains (`~8.2 KB` across a head record + 2 overflow pages at `1024-D` and `1536-D`), whereas `SQ8`, `SQ4`, and `BQ1` remain 100% inline on single 4 KB hot pages up to `3960-D` (`4096-D` for `SQ4`/`BQ1`).

#### 2. Warm-Cache Build Speed, Search Latency, and Recall (`10,000` vectors, `150` queries)

| Dimensions | Mode | Build (`vec/s`) | `ef=64` `p50 / p95` | `ef=64` `Recall@10` | `ef=128` `p50 / p95` | `ef=128` `Recall@10` | `MRR@10` |
|-----------:|------|----------------:|--------------------:|--------------------:|---------------------:|---------------------:|---------:|
| **384-D** | `f32` | `2,290` | `73 / 86 µs` | `100.00%` | `169 / 191 µs` | `100.00%` | `1.000` |
| **384-D** | **`SQ8` (default)** | **`3,012`** | **`67 / 78 µs`** | **`100.00%`** | **`140 / 150 µs`** | **`100.00%`** | **`1.000`** |
| **384-D** | `SQ4` | `3,106` | `88 / 102 µs` | `99.80%` | `173 / 187 µs` | `99.80%` | `0.993` |
| **768-D** | `f32` | `1,252` | `146 / 173 µs` | `100.00%` | `319 / 346 µs` | `100.00%` | `1.000` |
| **768-D** | **`SQ8` (default)** | **`1,925`** | **`96 / 108 µs`** | **`100.00%`** | **`200 / 211 µs`** | **`100.00%`** | **`1.000`** |
| **768-D** | `SQ4` | `2,080` | `128 / 144 µs` | `99.93%` | `244 / 262 µs` | `99.93%` | `1.000` |
| **1024-D** | `f32` | `625` | `330 / 392 µs` | `100.00%` | `727 / 804 µs` | `100.00%` | `1.000` |
| **1024-D** | **`SQ8` (default)** | **`1,441`** | **`122 / 137 µs`** | **`100.00%`** | **`247 / 271 µs`** | **`100.00%`** | **`1.000`** |
| **1024-D** | `SQ4` | `1,650` | `162 / 177 µs` | `99.87%` | `307 / 331 µs` | `99.87%` | `1.000` |
| **1024-D** | **`BQ1` (opt-in)** | **`3,450`** | **`100 / 128 µs`** | `96.40%` | **`178 / 197 µs`** | `96.40%` | **`1.000`** |
| **1536-D** | `f32` | `450` | `405 / 453 µs` | `100.00%` | `906 / 993 µs` | `100.00%` | `1.000` |
| **1536-D** | **`SQ8` (default)** | **`1,056`** | **`159 / 175 µs`** | **`100.00%`** | **`324 / 349 µs`** | **`100.00%`** | **`1.000`** |
| **1536-D** | `SQ4` | `1,221` | `212 / 238 µs` | `99.80%` | `395 / 416 µs` | `99.87%` | `1.000` |
| **1536-D** | **`BQ1` (opt-in)** | **`3,019`** | **`116 / 164 µs`** | `92.60%` | **`183 / 228 µs`** | **`97.13%`** | **`1.000`** |

> **Why is `SQ8` slightly faster than `SQ4` when the whole index fits in RAM?**
> Because `SQ8` uses 256 quantization steps instead of 16, its analytical error bound `l2_err` is ~9× tighter. During Stage-2 exact `f32` rescoring, `SQ8`'s tight `d_lower` prunes ~75% of beam candidates without reading their cold `f32` pages, whereas `SQ4`'s wider bound checks ~3.5× more cold `f32` candidates to guarantee `99.8–99.9%` exact-equivalent recall. That is why **`SQ8` remains the default** whenever the hot tier fits in cache.

#### 3. Why `BQ1` Is Restricted to `dimensions >= 1024` (Anisotropic Rogue-Spike Stress Test)

Real Transformer embeddings (`BERT`, `BGE`, `OpenAI`) exhibit a shared mean cone bias plus a handful of high-kurtosis "rogue outlier dimensions" (`10×` standard deviation spikes carrying ~40–50% of L2 energy). Testing anisotropic rogue-spike embeddings across dimensions reveals both why Hadamard rotation is required and why `BQ1` is gated below `1024-D`:

| Dimensions | `f32` `Recall@10` | `SQ8` `Recall@10` | `SQ4` (Hadamard) | `BQ1` (Hadamard + 8×1) | Unrotated Naive 1-Bit Sign | Public API Status |
|-----------:|------------------:|------------------:|-----------------:|-----------------------:|---------------------------:|-------------------|
| **384-D** | `99.87%` | `99.93%` | `99.67%` | `62.20%` *(internal)* | `21.73%` | **Blocked (`< 1024-D`)** |
| **768-D** | `100.00%` | `100.00%` | `100.00%` | `85.60%` *(internal)* | `61.47%` | **Blocked (`< 1024-D`)** |
| **1024-D** | `100.00%` | `100.00%` | `100.00%` | **`94.20%`** | `72.87%` | **Allowed (`>= 1024-D`)** |
| **1536-D** | `100.00%` | `100.00%` | `100.00%` | **`96.00%`** | `75.27%` | **Allowed (`>= 1024-D`)** |

At `384-D` and `768-D`, 1-bit sign hyperplanes lack angular resolution on anisotropic manifolds (`62.2%` and `85.6%` even after Hadamard rotation + cold `f32` rescoring). Starting at **`1024-D`**, concentration of measure combined with zero-training base-4 Walsh-Hadamard rotation lifts `BQ1` into the `94.2%–96.0%` band (`+20.7` to `+21.3` points higher than unrotated 1-bit sign!). Meanwhile, **`SQ4` holds `99.67%–100.00%` across every dimension** from `384-D` to `1536-D`.

#### 4. The Three On-Disk Memory Regimes (`12,000 × 1536-D` Persisted `.ltdb`, `ef_search = 64`)

Reopening the exact same persisted `12,000`-vector `1536-D` `.ltdb` files under three `BufferPool` budgets (`36 MiB`, `14 MiB`, and `6.5 MiB`) shows the exact working-set crossover where each quantized tier wins:

| Buffer Pool Budget | Mode | `.ltdb` File | Hot Working Set | Pool Hit % | Disk Misses / q | Cold Recycles / q | `p50 / p95` Latency | `Recall@10` |
|--------------------|------|-------------:|----------------:|-----------:|----------------:|------------------:|--------------------:|------------:|
| **36 MiB (Desktop)** | `f32` | `97.66 MiB` | `97.66 MiB` | `62.71%` | `936.1` | `0.0` | `1,550 / 2,072 µs` | `100.00%` |
| **36 MiB (Desktop)** | **`sq8` (Winner)** | `121.09 MiB` | **`27.16 MiB`** | **`97.44%`** | **`24.0`** | **`13.7`** | **`206 / 276 µs`** | **`100.00%`** |
| **36 MiB (Desktop)** | `sq4` | `107.03 MiB` | `13.09 MiB` | `93.48%` | `71.2` | `48.0` | `280 / 354 µs` | `99.90%` |
| **36 MiB (Desktop)** | `bq1` | `100.26 MiB` | `6.32 MiB` | `93.43%` | `54.1` | `5.9` | `200 / 281 µs` | `86.50%` |
| **14 MiB (Constrained)** | `f32` | `97.66 MiB` | `97.66 MiB` | `44.99%` | `1,380.9` | `0.0` | `1,944 / 5,918 µs` | `100.00%` |
| **14 MiB (Constrained)** | `sq8` | `121.09 MiB` | `27.16 MiB` *(spills)* | `55.62%` | `415.9` | `56.5` | `683 / 924 µs` | `100.00%` |
| **14 MiB (Constrained)** | **`sq4` (Winner)** | `107.03 MiB` | **`13.09 MiB` *(fits!)*** | **`88.53%`** | **`125.3`** | **`125.3` *(0 hot misses)*** | **`300 / 349 µs` (`2.3×` vs `sq8`)** | **`99.90%`** |
| **14 MiB (Constrained)** | `bq1` | `100.26 MiB` | `6.32 MiB` *(fits!)* | `91.34%` | `71.3` | `71.3` | `207 / 286 µs` | `86.50%` |
| **6.5 MiB (Edge / Tight)** | `f32` | `97.66 MiB` | `97.66 MiB` | `38.12%` | `1,553.5` | `0.0` | `1,938 / 2,978 µs` | `100.00%` |
| **6.5 MiB (Edge / Tight)** | `sq8` | `121.09 MiB` | `27.16 MiB` *(spills)* | `27.02%` | `683.8` | `56.5` | `1,094 / 1,473 µs` | `100.00%` |
| **6.5 MiB (Edge / Tight)** | `sq4` | `107.03 MiB` | `13.09 MiB` *(spills)* | `50.67%` | `539.2` | `191.4` | `724 / 895 µs` | `99.90%` |
| **6.5 MiB (Edge / Tight)** | **`bq1` (Winner)** | `100.26 MiB` | **`6.32 MiB` *(fits!)*** | **`88.34%`** | **`96.0`** | **`96.0` *(0 hot misses)*** | **`224 / 320 µs` (`4.9×` vs `sq8`)** | `86.50%` (`97%` @ `ef=128`) |

Notice the `Misses/q == ColdRec/q` signature when a quantized tier fits inside the buffer pool (`125.3 == 125.3` for `sq4` at `14 MiB`, and `96.0 == 96.0` for `bq1` at `6.5 MiB`): **100% of HNSW graph navigation runs with zero disk faults**, and every disk read is a final Stage-2 `fetchPageCold` rescore that recycles one scratch frame without evicting a single hot vector or neighbor-list page.

#### 5. When and Why to Choose Each Setting

| Choose This Mode | When Your Workload Looks Like This | What You Gain | What You Trade Off |
|------------------|------------------------------------|---------------|--------------------|
| **`sq8` (Default)** | General-purpose local/server RAG across any dimension (`64`–`3960-D`) when `~1 B × D × N` fits in your buffer pool | **`100.0%` exact-equivalent `Recall@10`**, fastest warm-cache search (tight lower bound skips ~75% of cold `f32` reads), `4–6×` less hot RAM than `f32`, format-5 compatible | `~20%` larger `.ltdb` file on disk (stores hot `VSQ8` alongside cold `f32`); spills cache `2×` sooner than `sq4` |
| **`sq4` (Opt-in)** | Large `384`–`1536-D` corpora on memory-constrained laptops/containers where `SQ8` overflows the buffer pool | **`2.0–2.5×` smaller hot RAM than `SQ8`** (`10–14×` smaller than `f32`), **`2.3×` faster on-disk queries** when `SQ4` fits in pool and `SQ8` spills, while keeping **`99.7–100.0%` `Recall@10`** across all dimensions | ~25–33% slower than `SQ8` *when both fit completely in RAM* (wider 4-bit error bound rescores more cold `f32` candidates); raises `min_reader_version` to 6 |
| **`bq1` (Opt-in, `dims >= 1024`)** | Multi-hundred-thousand or multi-million high-dimensional embeddings (`1024-D` `voyage-3`/`bge-large`, `1536-D`+ OpenAI) under tight RAM or bulk-ingest SLAs | **`8.7–9.0×` smaller hot RAM than `SQ8`** (`36–52×` smaller than `f32`), **`2.8–3.0×` faster HNSW index builds** (`6.7×` vs `f32`), **`4.9×` faster tight-pool queries**, fastest warm search (`ef=128` in `183 µs` with `97.1%` recall & `1.000` MRR) | `~3–6%` `Recall@10` drop at `ef=128` (`~7–13%` at `ef=64`, so pair `bq1` with `ef_search = 128` when recall-sensitive); disallowed below `1024-D` |
| **`f32` (Opt-in)** | Tiny datasets (`< 10k` low-dim vectors) where avoiding the `+12–25%` two-tier disk overhead matters more than RAM or build speed | Zero auxiliary hot-tier pages on disk (`97.7 MiB` vs `121.1 MiB` for `12k × 1536-D`), zero quantization metadata | **`4–52×` larger active RAM working set**, **`2.3–6.7×` slower HNSW builds**, and severe SSD thrashing above `1,016-D` due to `VOF1` overflow page chains |

## Performance Characteristics

| Operation | Complexity | Notes |
|-----------|------------|-------|
| Insert | O(log n) | Builds graph connections |
| Search (k-NN) | O(log n) | Independent of k for small k |
| Delete | Local, plus an occasional full pass | Repairs the removed vector's neighbours (see below) |
| Memory | O(n × m × layers) | ~1KB per vector at m=16 |

Removing a vector, which includes replacing one, finds the nodes that link to it
through its own neighbour lists. Each drops the link and, if that leaves room,
takes the nearest of the removed node's other neighbours that passes the same
diversity rule as neighbour selection. Links from nodes the removed one had
pruned from its own lists cannot be found that way; those ids are remembered and
dropped in one pass over every list before the next save, or sooner once they
reach about 3% of the index, or before the same id is inserted again. Search
skips ids that are no longer in the index, so a saved graph never names a
missing one.

### Tuning Guidelines

Through a database, `ef_search` is the only knob once the index exists; `m` and
`ef_construction` are chosen when it is created:

**For higher recall:**
- Increase `ef_search` (e.g., 100-200)

**For faster search:**
- Decrease `ef_search` (e.g., 32)
- Accept lower recall

A `k` larger than `ef_search` widens the beam to `k` on its own, so there is no
need to raise `ef_search` just to get more results.

When you create the database, or build an `HnswIndex` directly, you can also
raise `ef_construction` (e.g., 400) for a better-connected graph, or raise `m` up
to 32 (with `m_max0` up to 64; see [Configuration](#configuration)).

## Complete Example

This uses the index directly, below the database layer. Opening the
`PageManager` is left out; `page_manager` is a `*lattice.PageManager`.

```zig
const std = @import("std");
const lattice = @import("lattice");

pub fn main() !void {
    var gpa = std.heap.DebugAllocator(.{}){};
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    // Setup storage (abbreviated): a 4 MiB buffer pool over an open PageManager
    var buffer_pool = try lattice.BufferPool.init(allocator, page_manager, 4 * 1024 * 1024);
    defer buffer_pool.deinit();

    // Initialize embedding client (optional)
    var embedder = lattice.EmbeddingClient.init(allocator, .{
        .endpoint = "http://localhost:11434/api/embeddings",
    });
    defer embedder.deinit();

    // Initialize vector storage and HNSW index
    var vector_storage = try lattice.VectorStorage.init(allocator, &buffer_pool, 384);

    var hnsw = lattice.HnswIndex.init(allocator, &buffer_pool, &vector_storage, .{
        .dimensions = 384, // must match the embedding model's output
        .metric = .cosine,
    });
    defer hnsw.deinit();

    // Index some documents
    const docs = [_][]const u8{
        "Zig is a systems programming language",
        "Rust focuses on memory safety",
        "Go emphasizes simplicity and concurrency",
    };

    for (docs, 0..) |doc, i| {
        const embedding = try embedder.embed(doc);
        defer allocator.free(embedding);
        try hnsw.insert(i, embedding);
    }

    // Search
    const query_embedding = try embedder.embed("memory safe language");
    defer allocator.free(query_embedding);

    const results = try hnsw.search(query_embedding, 3, null);
    defer hnsw.freeResults(results);

    for (results) |result| {
        std.debug.print("Doc {}: distance {d:.4}\n", .{ result.node_id, result.distance });
    }
}
```

## SIMD-Optimized Distance Functions

Distance calculations use Zig's `@Vector` for portable SIMD acceleration. This provides 4-8x speedup over scalar implementations for typical embedding dimensions (384, 768, 1536).

```zig
// All distance functions are SIMD-optimized
const dist = lattice.vector.distance.euclideanDistance(vec_a, vec_b);
const cos_dist = lattice.vector.distance.cosineDistance(vec_a, vec_b);
const ip_dist = lattice.vector.distance.innerProductDistance(vec_a, vec_b);

// Additional utilities
const dot = lattice.vector.distance.dotProduct(vec_a, vec_b);
const magnitude = lattice.vector.distance.norm(vec);
lattice.vector.distance.normalize(vec);  // in-place
```

Implementation details:
- Processes 8 floats at a time (AVX-256 compatible)
- The dot product and squared Euclidean distance unroll four SIMD steps into
  four independent accumulators, so long vectors are not held to the latency of
  one chain of adds; fused multiply-add is not used
- Handles non-aligned remainder with scalar fallback
- Works on ARM NEON (128-bit, processed as 2×4)

## Current Limitations

1. **Fixed index settings per database**: the metric, `m` and `ef_construction`
   are chosen when the index is created and cannot be changed for it; only
   `ef_search` can be set per query. Changing them means exporting and importing
   into a new database.
2. **Registry saved at flush**: the node registry is written to `hnsw_node_tree`
   before each flush of the buffer pool, not on every insert. If it is missing
   or invalid on open, the whole graph is rebuilt from the stored vectors.
3. **Cosine reads back normalised**: the file keeps only the unit-length copy
   of each vector, so the original magnitude is not recoverable.
4. **Filtered search is exact or approximate by size**: Cypher `<=>` searches
   among the pattern's candidate nodes (`Database.vectorSearchAmongInTxn`). A set
   of `count` nodes with `count² ≤ ef_search × m_max0 × vectors` is measured node
   by node (exact); a larger one goes through the graph with the set as a filter
   (`HnswIndex.searchFiltered`), whose beam keeps only members as results and
   walks through the rest. The crossover is where the two measured the same at
   10k and 100k vectors of 128 dimensions. A threshold with no `LIMIT` still
   doubles `k` until the farthest result passes it.
5. **Single writer, parallel readers**: Concurrent read threads execute HNSW
   searches in parallel under the database handle's shared `RwLock`, while
   inserts and removals run under the exclusive write lock.

## Future Enhancements

1. **Product quantization (PQ) codebooks**: Optional sub-bit codebook compression
   for sub-1024-D multi-million-vector datasets below `SQ4`'s 0.5 byte/dim floor
2. **Parallel bulk HNSW construction**: Multi-threaded graph construction during
   initial bulk loads
