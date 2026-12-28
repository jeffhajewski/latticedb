# `@hajewski/latticedb-wasm`

Zero-dependency WebAssembly (`wasm32-wasi` + `simd128`) SDK for **[LatticeDB](https://latticedb.org)** — an embedded single-file property-graph database combining Cypher traversal, two-tier SQ8/f32 HNSW vector search, positional BM25 full-text search, Personalized PageRank, Temporal `AS OF` queries, and Copy-on-Write branching in a **~1.9 MB** WebAssembly module.

- **Zero native addons** — runs identically in Browsers, WebWorkers, Node.js 18+, Deno, Bun, and Cloudflare Workers.
- **Zero COOP/COEP header requirements** — runs on standard single-threaded `WebAssembly.Memory` with 128-bit SIMD acceleration (`simd128`), so no `SharedArrayBuffer` cross-origin isolation headers are required.
- **Full WASI Virtual Filesystem + Pluggable Persistence** — open `:memory:` or file-backed virtual databases (`notes.ltdb` + `-wal`), and persist `.ltdb` snapshots directly to **Origin Private File System (`OpfsStorageAdapter`)**, **IndexedDB (`IndexedDBStorageAdapter`)**, or custom object stores.
- **Byte-for-byte `.ltdb` compatibility** — databases exported with `db.serialize()` open directly in the native `lattice` CLI, LatticeDB Studio, Python, TypeScript (`@hajewski/latticedb`), Go, Java, and Swift.

## Installation

```bash
npm install @hajewski/latticedb-wasm
```

## Quick Start (Node.js, Bun, Deno & Bundlers)

```ts
import { LatticeDatabase, hashEmbed } from '@hajewski/latticedb-wasm';

const db = await LatticeDatabase.open(':memory:');

db.createNodeFtsIndex('Memory', 'text');
db.createNodeVectorIndex('Memory', 'vec', 64, { metric: 'cosine' });
db.createNodePropertyIndex('Entity', 'name');

db.query(
  `CREATE (m:Memory {title: $title, text: $text, vec: $vec})-[:MENTIONS]->(e:Entity {name: $entity})`,
  {
    title: 'Two-Tier HNSW',
    text: 'Traverses SQ8 quantized vectors in RAM and rescores exact f32 candidates',
    vec: hashEmbed('SQ8 quantized HNSW vector search', 64),
    entity: 'HNSW Index',
  }
);

// Hybrid Cypher: BM25 full-text (@@) + HNSW vector distance (<=>) + graph traversal
const { rows } = db.query(
  `MATCH (m:Memory)-[:MENTIONS]->(e:Entity)
   WHERE m.text @@ $keywords
   RETURN m.title AS title, e.name AS entity, m.vec <=> $qvec AS dist
   ORDER BY dist ASC`,
  {
    keywords: 'HNSW OR quantized',
    qvec: hashEmbed('fast vector similarity search', 64),
  }
);

console.log(rows);
await db.close();
```

## Browser Persistence with OPFS (`OpfsStorageAdapter`) & IndexedDB

Persist file-backed `.ltdb` databases directly inside the user's browser with Origin Private File System (falling back to `IndexedDBStorageAdapter` if desired):

```ts
import {
  LatticeDatabase,
  OpfsStorageAdapter,
  IndexedDBStorageAdapter,
} from '@hajewski/latticedb-wasm';

const storage = OpfsStorageAdapter.isSupported()
  ? new OpfsStorageAdapter({ directory: 'my-agent-app' })
  : new IndexedDBStorageAdapter({ dbName: 'my-agent-app' });

// Automatically hydrates `notes.ltdb` from OPFS/IndexedDB if it already exists
const db = await LatticeDatabase.open('notes.ltdb', {
  storage,
   wasm: '/assets/lattice.wasm', // Optional custom URL; defaults to bundled lattice.wasm
});

db.exec(`
  MERGE (a:Note {slug: 'wasm-opfs'})
  SET a.text = 'Persisted locally in Browser OPFS with full ACID WAL checkpoints';
`);

// Checkpoint WAL into `notes.ltdb` and flush bytes to OPFS / IndexedDB
await db.persist();
await db.close();
```

## Cloudflare Workers + R2 `.ltdb` Snapshots

Cloudflare Workers compile `.wasm` imports into `WebAssembly.Module` at deploy time. Pass the imported module via `{ wasm }` and hydrate per-tenant or per-agent `.ltdb` files directly from R2 or KV:

```ts
import { LatticeDatabase } from '@hajewski/latticedb-wasm';
import latticeWasm from '@hajewski/latticedb-wasm/lattice.wasm';

export interface Env {
  GRAPHS_BUCKET: R2Bucket;
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const q = url.searchParams.get('q') ?? 'crash recovery';

    const obj = await env.GRAPHS_BUCKET.get('tenant-42.ltdb');
    const db = obj
      ? await LatticeDatabase.deserialize(await obj.arrayBuffer(), { wasm: latticeWasm })
      : await LatticeDatabase.open(':memory:', { wasm: latticeWasm });

    try {
      const context = db.retrieveContext({
        query: q,
        maxHops: 2,
        maxNodes: 15,
        maxTokens: 1500,
        useHashEmbed: true,
      });
      return Response.json(context);
    } finally {
      await db.close();
    }
  },
};
```

## Speculative Copy-on-Write Branching (`fork` / `diff` / `mergeFork`)

Isolate speculative agent writes on O(1) Copy-on-Write forks, inspect the structural delta, and merge verified mutations back atomically:

```ts
const branch = db.fork();

branch.exec(`CREATE (:Hypothesis {claim: 'Isolated from main database', confidence: 0.92})`);

const delta = branch.diff(db);
console.log(delta.summary); // { nodes_added: 1, nodes_modified: 0, ... }

const mergeStats = db.mergeFork(branch);
console.log(mergeStats.nodesAdded); // 1n
await branch.close();
```

## API Overview

| Method | Description |
| --- | --- |
| `await LatticeDatabase.open(path?, options?)` | Open `':memory:'` or a virtual-FS file (`'notes.ltdb'`), optionally backed by `storage` |
| `await LatticeDatabase.deserialize(bytes, options?)` | Open a writable database from `.ltdb` bytes (`Uint8Array` / `ArrayBuffer`) |
| `db.query(cypher, params?)` | Run parameterized Cypher returning `{ columns, rows }` via binary `LPR1` wire format |
| `db.exec(cypher, params?)` | Execute one or more semicolon-separated Cypher statements |
| `db.createNodePropertyIndex(label, prop)` | Declare a B+Tree equality index on `(label, property)` |
| `db.createNodeFtsIndex(label, prop)` | Declare a positional BM25 full-text index (`@@` in Cypher) |
| `db.createNodeVectorIndex(label, prop, dims, opts?)` | Declare a two-tier SQ8 + f32 HNSW vector index (`<=>` in Cypher) |
| `db.hashEmbed(text, dims?)` / `hashEmbed(text, dims?)` | Built-in deterministic L2-normalized feature-hashing embedder |
| `db.retrieveContext(options)` | One-call BM25 + HNSW + RRF + Forward-Push PPR GraphRAG context retrieval |
| `db.personalizedPageRank(seeds, options?)` | Forward-Push Local Personalized PageRank (`CALL algo.ppr`) |
| `db.fork()` / `fork.diff(base)` / `db.mergeFork(fork)` | Instant Copy-on-Write branching, structural diff, and 3-way ACID merge |
| `db.serialize()` | Export self-contained `.ltdb` binary `Uint8Array` |
| `await db.persist()` | Checkpoint WAL and flush `.ltdb` bytes to the configured `StorageAdapter` |
| `await db.close()` | Close handle, fold WAL into VFS, and flush attached `StorageAdapter` |

## Building & Testing from Source

From the repository root:

```bash
zig build wasm
cd bindings/wasm
npm run stage:wasm
npm test
```

## License

MIT
