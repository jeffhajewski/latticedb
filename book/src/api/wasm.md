# WebAssembly API (`@hajewski/latticedb-wasm`)

Zero-dependency WebAssembly (`wasm32-wasi` + `simd128`) SDK for running the full LatticeDB property-graph, two-tier `VSQ8` + `f32` HNSW vector, BM25 full-text, Cypher, Personalized PageRank, CSR graph analytics, and Copy-on-Write branching engine in **Browsers**, **WebWorkers**, **Cloudflare Workers**, **Deno**, **Bun**, and **Node.js 18+**.

- **No COOP/COEP headers required:** Runs on standard `WebAssembly.Memory` with 128-bit SIMD (`simd128`) without `SharedArrayBuffer`.
- **Pluggable persistence:** Ships `MemoryStorageAdapter`, `IndexedDBStorageAdapter`, and `OpfsStorageAdapter` (Origin Private File System) over a complete WASI virtual filesystem supporting `.ltdb` + `-wal` durability.
- **Portable `.ltdb` format:** Snapshots exported via `db.serialize()` open byte-for-byte in the native `lattice` CLI, Studio, Python, TypeScript (`@hajewski/latticedb`), Go, Java, Swift, and Rust.

## Installation

```bash
npm install @hajewski/latticedb-wasm
```

## Quick Start

```typescript
import { LatticeDatabase, hashEmbed } from "@hajewski/latticedb-wasm";

const db = await LatticeDatabase.open(":memory:");

db.createNodeFtsIndex("Memory", "text");
db.createNodeVectorIndex("Memory", "vec", 64, { metric: "cosine" });
db.createNodePropertyIndex("Entity", "name");

db.query(
  `CREATE (m:Memory {title: $title, text: $text, vec: $vec})-[:MENTIONS]->(e:Entity {name: $entity})`,
  {
    title: "Two-Tier HNSW",
    text: "Traverses SQ8 quantized vectors in RAM and rescores exact f32 candidates",
    vec: hashEmbed("SQ8 quantized HNSW vector search", 64),
    entity: "HNSW Index",
  }
);

const { rows } = db.query(
  `MATCH (m:Memory)-[:MENTIONS]->(e:Entity)
   WHERE m.text @@ $keywords
   RETURN m.title AS title, e.name AS entity, m.vec <=> $qvec AS dist
   ORDER BY dist ASC`,
  {
    keywords: "HNSW OR quantized",
    qvec: hashEmbed("fast vector similarity search", 64),
  }
);

console.log(rows);
await db.close();
```

## Browser Persistence (OPFS & IndexedDB)

```typescript
import {
  LatticeDatabase,
  OpfsStorageAdapter,
  IndexedDBStorageAdapter,
} from "@hajewski/latticedb-wasm";

const storage = OpfsStorageAdapter.isSupported()
  ? new OpfsStorageAdapter({ directory: "my-agent-app" })
  : new IndexedDBStorageAdapter({ dbName: "my-agent-app" });

const db = await LatticeDatabase.open("notes.ltdb", { storage });

db.exec(`
  MERGE (n:Note {slug: 'local-first'})
  SET n.text = 'Persisted locally in Browser OPFS with ACID WAL checkpoints';
`);

await db.persist();
await db.close();
```

## Core API Summary

| Method | Description |
|--------|-------------|
| `await LatticeDatabase.open(path?, options?)` | Open `":memory:"` or a virtual-FS `.ltdb` database backed by `storage` |
| `await LatticeDatabase.deserialize(bytes, options?)` | Open a writable database from a `Uint8Array` or `ArrayBuffer` `.ltdb` snapshot |
| `db.query(cypher, params?)` | Execute parameterized Cypher decoded via packed binary `LPR1` wire format |
| `db.exec(cypher, params?)` | Run semicolon-separated multi-statement Cypher scripts |
| `db.createNodePropertyIndex(label, prop)` | Declare an ordered B+Tree property index |
| `db.createNodeFtsIndex(label, prop)` | Declare a positional BM25 full-text index (`@@`) |
| `db.createNodeVectorIndex(label, prop, dims, opts?)` | Declare a two-tier `VSQ8` + `f32` HNSW vector index (`<=>`) |
| `db.retrieveContext(options)` | One-call BM25 + HNSW + RRF + Forward-Push PPR GraphRAG context retrieval |
| `db.personalizedPageRank(seeds, options?)` | Forward-Push Local Personalized PageRank |
| `db.fork()` / `fork.diff(base)` / `db.mergeFork(fork)` | Instant Copy-on-Write sandbox branching, diff, and 3-way ACID merge |
| `db.serialize()` | Export a portable `.ltdb` binary `Uint8Array` |
| `await db.persist()` / `await db.close()` | Checkpoint WAL and flush `.ltdb` bytes to the configured `StorageAdapter` |
