# Working with Embeddings

LatticeDB supports storing and searching vector embeddings on nodes. This guide covers the embedding options and how to use them.

## Overview

To use embeddings:

1. Enable vector storage when creating the database
2. Generate embeddings (built-in native GGUF BERT engine, hash helper, local Python/Node adapters, or HTTP service)
3. Attach embeddings to nodes
4. Search by similarity

## Enabling Vector Storage

```python
from latticedb import Database

db = Database(
    "mydb.db",
    create=True,
    enable_vectors=True,
    vector_dimensions=128,   # Must match your embedding dimensions
    vector_metric="cosine",  # or "euclidean" or "dot_product"; fixed once created
)
db.open()
```

```typescript
const db = new Database("mydb.db", {
  create: true,
  enableVectors: true,
  vectorDimensions: 128,
});
await db.open();
```

The vector index is created with the database, and its configuration (dimensions,
metric, `vector_m`, `vector_ef_construction`) is stored in the file. Later opens
need no vector options: `Database("mydb.db")` opens the index as it was created,
also after a crash. An option you do pass must match the file, or the open fails
with a configuration-mismatch error (`LatticeConfigMismatchError` in Python). The
TypeScript options are `vectorMetric`, `vectorM` and `vectorEfConstruction`; the
CLI's are `lattice create --vector-metric=cosine|euclidean|dot_product --vector-m=<n>
--vector-ef-construction=<n>`.

The metric decides what a distance means, and smaller is always nearer: cosine
distance (1 minus cosine similarity, the default and the usual choice for text
embeddings), Euclidean (L2) distance, or the negated dot product. It cannot be
changed once the index exists; to change it, export the database and import it into
one created with the new metric. See
[Distance Metric](../cypher/vector-search.md#distance-metric).

A node holds one vector, and Cypher reads it as `n.embedding`. `set_vector` takes
a key argument, which must be `"embedding"` (an empty key also works); any other
key is rejected with an unsupported-operation error rather than stored under that
name. Setting a vector on a node that already has one replaces it. On a database
created without a vector index, setting a vector, inserting nodes with vectors and
searching them fail with an unsupported-operation error that says so (before
0.18.1, an I/O error); opening the database with vectors enabled adds an index.

`get_vector` reads a node's vector back, and `remove_vector` takes it away: the
node stays, with its labels and properties, and vector search no longer returns
it. Removing a vector the node does not have does nothing. In Cypher,
`REMOVE n.embedding` and `SET n.embedding = null` do the same, and
`SET n.embedding = $vector` (or `embedding` in a `CREATE` or `MERGE` map) sets
the vector, on a database with a vector index. Removing a node's
labels leaves its vector alone, and deleting the node removes it.

```python
with db.write() as txn:
    vector = txn.get_vector(node.id)   # None if the node has no vector
    txn.remove_vector(node.id)
    txn.commit()
```

The other bindings have the same calls: `getVector`/`removeVector` in
TypeScript and Java, `GetVector`/`RemoveVector` in Go, and
`lattice_node_get_vector`/`lattice_node_remove_vector` in C. Before 0.18.0 there
was no way to remove a vector short of deleting the node.

Every component must be a finite number: a vector containing NaN or infinity is
rejected with an invalid-argument error, both when stored and when used as a
search query. Under the cosine metric the database keeps only the normalised
(unit-length) copy of a vector, so a committed vector reads back normalised. Under
the Euclidean and dot-product metrics vectors are kept as given.

## Native GGUF Embedding Engine (Built-in, Zero Dependencies)

LatticeDB compiles a native memory-mapped GGUF v2/v3 BERT-family inference engine (`F32`, `F16`, `Q8_0`, `Q4_0`, `Q4_1` quantizations, WordPiece and SentencePiece vocabularies, `CLS` and `MEAN` pooling) directly into `liblattice`. No Python runtime, ONNX runtime, PyTorch install, or external HTTP server is required.

On macOS, `liblattice` dynamically binds Apple's `Accelerate.framework` (AMX matrix coprocessor via `cblas_sgemm` for ultra-low ~2.5–4.6 ms single-query latency) and `Metal.framework` (unified-memory tiled `16x16` MSL GPU compute kernels with fused GELU for high-throughput multi-sequence batches). On Linux and Windows, it executes portable `@Vector(8, f32)` SIMD kernels.

### Model Presets, Mirrors, and Air-Gapped Paths

Pass a preset alias, a HuggingFace `hf://` URI, an `https://` URL, or a local `.gguf` file path anywhere LatticeDB accepts a model spec (omitting the model defaults to `$LATTICE_EMBED_MODEL`, or `bge-small`):

| Preset | Model | Dimensions | Size | Notes |
|--------|-------|-----------:|-----:|-------|
| `bge-small` *(default embedder)* | `BAAI/bge-small-en-v1.5` (`Q8_0`) | 384 | 35.1 MB | Strong retrieval quality, SHA-256 verified |
| `minilm` | `sentence-transformers/all-MiniLM-L6-v2` (`Q8_0`) | 384 | 23.8 MB | Ultra-fast 6-layer bi-encoder, SHA-256 verified |
| `bge-small-f16` | `BAAI/bge-small-en-v1.5` (`F16`) | 384 | 64.2 MB | Unquantized half-precision weights |
| `ms-marco-minilm` *(default reranker)* | `cross-encoder/ms-marco-MiniLM-L-6-v2` (`Q8_0`) | 384 | ~24.0 MB | Cross-encoder sequence-classification reranker (`reranker` alias) |

Models are downloaded atomically on first use, verified against their pinned SHA-256 digest when using a preset, cached on disk at `~/.cache/latticedb/models` (`%LOCALAPPDATA%\latticedb\models` on Windows), and kept memory-mapped in a thread-safe process-wide engine cache.

Environment variables control resolution and enterprise/self-hosted mirrors:

- `LATTICE_EMBED_MODEL`: Default preset, `hf://<org>/<repo>/<file.gguf>`, URL, or local `.gguf` path when no embedding model argument is supplied.
- `LATTICE_RERANK_MODEL`: Default cross-encoder reranker preset or `.gguf` path when no reranker model argument is supplied (defaults to `ms-marco-minilm`).
- `LATTICE_MODEL_CACHE_DIR`: Override the local `.gguf` cache directory.
- `LATTICE_MODEL_BASE_URL`: Point preset downloads at your own self-hosted mirror or S3/CDN bucket (`<LATTICE_MODEL_BASE_URL>/<filename>`), so users and CI jobs never touch HuggingFace directly.
- `HF_ENDPOINT` / `HF_TOKEN`: Custom HuggingFace mirror host and bearer token for private repositories.

You can pre-fetch or inspect models from the CLI before going offline:

```bash
lattice models list
lattice models pull bge-small
lattice embed "Write-ahead log crash recovery" --model=bge-small
```

### Inline Cypher `embed()`

Because the encoder lives inside the database engine, Cypher queries can embed text directly with `embed(text[, model])`:

```cypher
// Store a node and compute its 384-d semantic vector inline
CREATE (c:Chunk {
  text: "Write-ahead logging guarantees atomic crash recovery.",
  embedding: embed("Write-ahead logging guarantees atomic crash recovery.")
})
```

```cypher
// Search the HNSW index directly — embed($q) is evaluated once at plan open,
// pushed down into the HNSW search operator, and its distance is reused in RETURN/ORDER BY
MATCH (c:Chunk)
WHERE c.embedding <=> embed($q) < 0.35
RETURN c.text, c.embedding <=> embed($q) AS distance
ORDER BY distance
LIMIT 10
```

GraphRAG context retrieval and entity resolution can also embed queries automatically inside the engine:

```cypher
CALL db.retrieveContext("How does crash recovery work?", {
  useLocalEmbed: true,
  embedModel: "bge-small",
  tokenBudget: 2000
})
YIELD node, score, text
RETURN text, score
```

### Programmatic Native Embeddings

**Python:**
```python
from latticedb.embedding import native_embed, native_embed_batch, native_embed_info

info = native_embed_info("bge-small")  # dimensions=384, backend="apple_accelerate_amx" | ...
vec = native_embed("Write-ahead log crash recovery")
batch = native_embed_batch(["WAL recovery", "HNSW vector quantization"], model="bge-small")
```

**TypeScript:**
```typescript
import { nativeEmbed, nativeEmbedBatch, nativeEmbedInfo } from "@hajewski/latticedb/embedding";

const info = nativeEmbedInfo("bge-small");
const vec = nativeEmbed("Write-ahead log crash recovery");
const batch = nativeEmbedBatch(["WAL recovery", "HNSW vector quantization"], "bge-small");
```

**Go:**
```go
import "github.com/jeffhajewski/latticedb/bindings/go/embedding"

info, err := embedding.NativeInfo("bge-small", true)
vec, err := embedding.Native("Write-ahead log crash recovery", "bge-small")
batch, err := embedding.NativeBatch([]string{"WAL recovery", "HNSW vector quantization"}, "bge-small")
```

**Java:**
```java
import io.latticedb.Embedding;
import java.util.List;

Embedding.LocalModelInfo info = Embedding.localModelInfo("bge-small", true);
float[] vec = Embedding.localEmbed("Write-ahead log crash recovery", "bge-small");
float[][] batch = Embedding.localEmbedBatch(List.of("WAL recovery", "HNSW vector quantization"), "bge-small");
```

### Native GGUF Cross-Encoder Reranking (`rerank()` & `native_rerank`)

Bi-encoder embeddings compress a query and a document independently into single vectors, which makes HNSW search sub-millisecond across millions of nodes—but fine-grained relevance among the top 20–50 candidates benefits enormously from joint token-by-token cross-attention.

LatticeDB builds a native GGUF cross-encoder sequence-classification pipeline directly into `liblattice`. It tokenizes `[CLS] query [SEP] document [SEP]` with segment-0 and segment-1 token-type embeddings, runs full bidirectional multi-head self-attention across query and document tokens jointly, applies the BERT pooler (`tanh`) and classification head, and outputs calibrated relevance probabilities $\sigma(z) \in [0.0, 1.0]$ (falling back automatically to normalized bi-encoder cosine similarity if pointed at a bi-encoder `.gguf`).

**Inline Cypher `rerank(query, text[, model])`:**
```cypher
// Fast first-stage HNSW candidate retrieval, rescored inline by the cross-encoder
MATCH (c:Chunk)
WHERE c.embedding <=> embed($q) < 0.45
WITH c
LIMIT 25
RETURN c.text, rerank($q, c.text) AS relevance
ORDER BY relevance DESC
LIMIT 5
```

**CLI:**
```bash
lattice models pull ms-marco-minilm
lattice rerank "how does crash recovery work?" \
  "Write-ahead log frames replay idempotently after an unclean shutdown." \
  "CSS grid layout aligns dashboard cards horizontally."
```

**Python, TypeScript, Go, and Java:**
```python
from latticedb.embedding import native_rerank

scores = native_rerank(
    "how does crash recovery work?",
    ["WAL frames replay idempotently on open.", "Unrelated UI note."],
)
```

```java
float[] scores = Embedding.localRerank(
        "how does crash recovery work?",
        List.of("WAL frames replay idempotently on open.", "Unrelated UI note."));
```

```typescript
import { nativeRerank } from "@hajewski/latticedb/embedding";

const scores = nativeRerank("how does crash recovery work?", [
  "WAL frames replay idempotently on open.",
  "Unrelated UI note.",
]);
```

```go
scores, err := embedding.NativeRerank(
    "how does crash recovery work?",
    []string{"WAL frames replay idempotently on open.", "Unrelated UI note."},
    "ms-marco-minilm",
)
```

## Hash Embeddings (Built-in)

`hash_embed` generates deterministic embeddings from text without an external service. It uses feature hashing to map text tokens to a fixed-dimension vector.

**When to use:** Testing, prototyping, or when keyword-level similarity is sufficient.

**Python:**
```python
from latticedb.embedding import hash_embed

vec = hash_embed("hello world", dimensions=128)
# Returns a numpy array of shape (128,)
```

**TypeScript:**
```typescript
import { hashEmbed } from "@hajewski/latticedb/embedding";

const vec = hashEmbed("hello world", 128);
// Returns a Float32Array of length 128
```

## Offline Local Embeddings (`LocalEmbedder`)

`LocalEmbedder` provides a unified batching interface for `AutoEmbedder` pipelines. By default (`backend="native"` / `backend: "native"`), it uses LatticeDB's built-in GGUF engine (`bge-small`, 384 dimensions) with **zero extra Python or Node.js packages**. You can also point it at a specific `.gguf` file or preset, lazy-load `fastembed` / `sentence-transformers` / `@huggingface/transformers`, or wrap any custom batch callable:

**Python (`native` [default], `fastembed`, `sentence-transformers`, `hash`, or custom `batch_fn`):**
```python
from latticedb.embedding import LocalEmbedder

# Zero-dependency native GGUF engine (defaults to "bge-small", 384-d)
embedder = LocalEmbedder()

# Or lazy-load fastembed (`pip install fastembed`) / wrap any custom batch callable:
onnx_embedder = LocalEmbedder(backend="fastembed")
custom = LocalEmbedder(batch_fn=my_batch_encoder, dimensions=384, normalize=True)

pipeline = db.auto_embed("Chunk", "text", embedder=embedder)
pipeline.backfill()  # Embeds pending nodes in packed multi-sequence batches
```

**TypeScript (`native` [default], `@huggingface/transformers`, `hash`, or custom `batchFn`):**
```typescript
import { LocalEmbedder } from "@hajewski/latticedb/embedding";

// Zero-dependency native GGUF engine (defaults to "bge-small", 384-d)
const embedder = new LocalEmbedder();

const pipeline = await db.autoEmbed({
  label: "Chunk",
  sourceProperty: "text",
  embedder,
});
await pipeline.backfill();
```

## HTTP Embedding Client

For production-quality semantic embeddings, use the HTTP client to connect to an embedding service.

The endpoint is the full URL the client POSTs to; nothing is appended to it. Give
Ollama's `/api/embeddings` path or OpenAI's `/v1/embeddings` path, not the
server's base URL: given `http://localhost:11434` alone, the client POSTs to `/`
on that server, which does not serve embeddings, and `embed` fails. The client
copies the endpoint, model and API key when it is created.

The timeout setting (`timeout_ms` in Python and C, `timeoutMs` in TypeScript and
Java, `TimeoutMS` in Go; 30 seconds by default, or when set to 0) is how long the
client waits for the server to start answering. A request that gets no response in that time fails with an I/O
error. Connecting, and reading the rest of a response that has begun, are not
bounded by it, and it is not applied on Windows.

### Ollama

```python
from latticedb.embedding import EmbeddingClient

with EmbeddingClient("http://localhost:11434/api/embeddings") as client:
    vec = client.embed("hello world")
```

```typescript
import { EmbeddingClient } from "@hajewski/latticedb/embedding";

const client = new EmbeddingClient({
  endpoint: "http://localhost:11434/api/embeddings",
});
const vec = client.embed("hello world");
client.close();
```

### OpenAI

```python
from latticedb.embedding import EmbeddingClient, EmbeddingApiFormat

with EmbeddingClient(
    "https://api.openai.com/v1/embeddings",
    model="text-embedding-3-small",
    api_format=EmbeddingApiFormat.OPENAI,
    api_key="sk-...",
) as client:
    vec = client.embed("hello world")
```

```typescript
import { EmbeddingClient, EmbeddingApiFormat } from "@hajewski/latticedb/embedding";

const client = new EmbeddingClient({
  endpoint: "https://api.openai.com/v1/embeddings",
  model: "text-embedding-3-small",
  apiFormat: EmbeddingApiFormat.OpenAI,
  apiKey: "sk-...",
});
const vec = client.embed("hello world");
client.close();
```

## Storing Embeddings

Attach a vector to a node within a write transaction:

```python
from latticedb.embedding import hash_embed

with db.write() as txn:
    node = txn.create_node(labels=["Chunk"], properties={"text": "some text"})
    embedding = hash_embed("some text", dimensions=128)
    txn.set_vector(node.id, "embedding", embedding)
    txn.commit()
```

## Searching

### Programmatic API

```python
query_vec = hash_embed("search query", dimensions=128)
results = db.vector_search(query_vec, k=10, ef_search=64)
for r in results:
    print(f"Node {r.node_id}: distance={r.distance:.4f}")
```

### Cypher

```cypher
MATCH (n:Chunk)
WHERE n.embedding <=> $query < 0.5
RETURN n.text
ORDER BY n.embedding <=> $query
LIMIT 10
```

In Cypher, `<=>` in `WHERE` searches among the nodes your pattern matches: a
threshold query returns every `Chunk` within the distance, however many there are
and whatever other nodes are nearer, and a `LIMIT` stops the search once it has
enough, also when an `ORDER BY` on the same distance comes between them. For the
nearest `k` over the whole database, use `vector_search`. See
[Vector Search in Cypher](../cypher/vector-search.md).

## Batch Insert

For bulk loading, `batch_insert_vectors` creates every node in a single batched transaction pass and constructs the HNSW graph using multi-core wave-parallel beam search once the batch crosses the parallel wave threshold:

```python
import numpy as np

with db.write() as txn:
    vectors = np.random.rand(10000, 128).astype(np.float32)
    node_ids = txn.batch_insert_vectors("Document", vectors)
    txn.commit()
```

## Choosing Dimensions

The `vector_dimensions` parameter is set when the database is created, is stored in the file, and must match the embedding model output:

| Model | Dimensions |
|-------|-----------|
| `bge-small` / `minilm` (built-in native GGUF) | 384 |
| `hash_embed` (built-in feature hash) | Configurable (default 128) |
| `text-embedding-3-small` (OpenAI) | 1536 |
| `text-embedding-3-large` (OpenAI) | 3072 |
| `nomic-embed-text` (Ollama) | 768 |
| `mxbai-embed-large` (Ollama) | 1024 |

Higher dimensions capture more semantic nuance but use more memory and slow down search.
