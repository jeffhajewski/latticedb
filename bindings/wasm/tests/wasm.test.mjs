import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import test from 'node:test';

import {
  Database,
  IndexedDBStorageAdapter,
  LatticeDatabase,
  LatticeError,
  LatticeErrorCode,
  LatticeQueryError,
  LatticeWasm,
  MemoryStorageAdapter,
  OpfsStorageAdapter,
  QueryErrorStage,
  Span,
  Value,
  VirtualFileSystem,
  hashEmbed,
  snapshotApplyBytes,
  snapshotDiffBytes,
  snapshotInspectDelta,
  snapshotManifestBytes,
  splitCypherStatements,
  version,
} from '../dist/esm/index.js';

const require = createRequire(import.meta.url);
const pkg = require('../package.json');

test(`dual ESM + CommonJS entrypoints expose identical v${pkg.version} runtime`, async () => {
  const cjs = require('../dist/cjs/index.js');
  assert.equal(typeof cjs.LatticeDatabase.open, 'function');
  assert.equal(typeof cjs.MemoryStorageAdapter, 'function');
  assert.equal(typeof cjs.OpfsStorageAdapter, 'function');
  assert.equal(typeof cjs.IndexedDBStorageAdapter, 'function');
  assert.equal(LatticeWasm, LatticeDatabase);
  assert.equal(Database, LatticeDatabase);

  const ver = await version();
  assert.equal(ver, pkg.version);

  const cjsDb = await cjs.LatticeDatabase.open(':memory:');
  try {
    assert.equal(cjsDb.version(), pkg.version);
    const res = cjsDb.query('RETURN 40 + 2 AS answer');
    assert.deepEqual(res.columns, ['answer']);
    assert.equal(res.rows[0].answer, 42n);
  } finally {
    await cjsDb.close();
  }
});

test('CRUD, multi-statement exec, rich parameter binding, and query diagnostics', async () => {
  const db = await LatticeDatabase.open(':memory:');
  try {
    db.createNodePropertyIndex('Agent', 'handle');
    db.exec(`
      // Multi-statement script with semicolons inside strings; preserved cleanly
      CREATE (n:Agent {handle: 'atlas', motto: 'ship; verify; repeat'});
      CREATE (n:Agent {handle: 'hermes', motto: 'low latency; zero deps'});
    `);

    const rawBytes = new Uint8Array([0xde, 0xad, 0xbe, 0xef]);
    const vec = new Float32Array([0.25, -0.5, 0.75, 1.0]);

    const bound = db.query(
      `RETURN
         $nil AS nil_val,
         $flag AS bool_val,
         $smallInt AS int_val,
         $bigInt AS big_val,
         $pi AS float_val,
         $forcedFloat AS forced_float,
         $text AS str_val,
         $blob AS bytes_val,
         $vec AS vec_val,
         $list AS list_val,
         $meta AS map_val`,
      {
        nil: null,
        flag: true,
        smallInt: 7,
        bigInt: 9007199254740993n,
        pi: 3.14159,
        forcedFloat: Value.float(5.0),
        text: 'Lattice WASM',
        blob: rawBytes,
        vec,
        list: ['alpha', 2, true, null, { nested: 'ok' }],
        meta: { env: 'edge', retries: 3, tags: ['wasm', 'simd128'] },
      }
    );

    assert.equal(bound.rows.length, 1);
    const row = bound.rows[0];
    assert.equal(row.nil_val, null);
    assert.equal(row.bool_val, true);
    assert.equal(row.int_val, 7n);
    assert.equal(row.big_val, 9007199254740993n);
    assert.ok(Math.abs(Number(row.float_val) - 3.14159) < 1e-6);
    assert.equal(typeof row.forced_float, 'number');
    assert.equal(row.forced_float, 5);
    assert.equal(row.str_val, 'Lattice WASM');
    assert.deepEqual(row.bytes_val, rawBytes);
    assert.ok(row.vec_val instanceof Float32Array);
    assert.equal(row.vec_val.length, 4);
    assert.ok(Math.abs(row.vec_val[2] - 0.75) < 1e-6);
    assert.deepEqual(row.list_val, ['alpha', 2n, true, null, { nested: 'ok' }]);
    assert.deepEqual(row.map_val, { env: 'edge', retries: 3n, tags: ['wasm', 'simd128'] });

    // Update + Delete CRUD verification
    db.query(`MATCH (a:Agent {handle: $h}) SET a.active = true`, { h: 'atlas' });
    const found = db.query(
      `MATCH (a:Agent) RETURN a.handle AS handle, a.active AS active ORDER BY handle`
    );
    assert.equal(found.rows.length, 2);
    assert.equal(found.rows[0].handle, 'atlas');
    assert.equal(found.rows[0].active, true);

    db.exec(`MATCH (a:Agent {handle: 'hermes'}) DETACH DELETE a`);
    const remaining = db.query(`MATCH (a:Agent) RETURN count(a) AS total`);
    assert.equal(remaining.rows[0].total, 1n);

    // Structured syntax error diagnostics
    assert.throws(
      () => db.query('MATCH (n:Agent WHERE broken syntax'),
      (err) => {
        assert.ok(err instanceof LatticeQueryError);
        assert.equal(err.stage, QueryErrorStage.Parse);
        assert.ok(err.location && err.location.line >= 1);
        return true;
      }
    );
  } finally {
    await db.close();
  }

  assert.equal(splitCypherStatements("CREATE (:A {x: 'a;b'}); /* ; */ CREATE (:B);").length, 2);
});

test('scoped HNSW vector search (<=>), hashEmbed, and positional BM25 FTS (@@)', async () => {
  const db = await LatticeDatabase.open(':memory:', { intMode: 'number' });
  try {
    db.createNodeFtsIndex('Doc', 'body');
    db.createNodeVectorIndex('Doc', 'embedding', 64, { metric: 'cosine' });
    assert.equal(db.hasNodeFtsIndex('Doc', 'body'), true);
    assert.equal(db.hasNodeVectorIndex('Doc', 'embedding'), true);

    const docs = [
      {
        slug: 'wal',
        body: 'ARIES write-ahead log crash recovery with CRC32C page checksums',
      },
      {
        slug: 'hnsw',
        body: 'Two-tier SQ8 quantized HNSW vector similarity index with SIMD128 distance kernels',
      },
      {
        slug: 'ppr',
        body: 'Forward-push Personalized PageRank expands BM25 and vector seeds for GraphRAG',
      },
    ];

    for (const d of docs) {
      const emb = hashEmbed(d.body, 64);
      assert.equal(emb.length, 64);
      db.query(`CREATE (:Doc {slug: $slug, body: $body, embedding: $emb})`, {
        slug: d.slug,
        body: d.body,
        emb,
      });
    }

    // Cypher <=> vector similarity search
    const qVec = db.hashEmbed('SIMD128 quantized HNSW vector search', 64);
    const vecRows = db.query(
      `MATCH (d:Doc)
       RETURN d.slug AS slug, d.embedding <=> $q AS dist
       ORDER BY dist ASC
       LIMIT 2`,
      { q: qVec }
    );
    assert.equal(vecRows.rows[0].slug, 'hnsw');
    assert.ok(Number(vecRows.rows[0].dist) < Number(vecRows.rows[1].dist));

    // Direct HNSW index search
    const directVec = db.vectorSearch(qVec, { label: 'Doc', property: 'embedding', k: 2 });
    assert.equal(directVec.length, 2);
    assert.ok(directVec[0].distance <= directVec[1].distance);

    // Cypher @@ BM25 full-text search + hybrid filter
    const ftsRows = db.query(
      `MATCH (d:Doc)
       WHERE d.body @@ 'ARIES OR "Personalized PageRank"'
       RETURN d.slug AS slug
       ORDER BY slug ASC`
    );
    assert.deepEqual(
      ftsRows.rows.map((r) => r.slug),
      ['ppr', 'wal']
    );

    // Direct BM25 + fuzzy typo-tolerant search
    const directFts = db.ftsSearch('Doc', 'body', 'checksums');
    assert.equal(directFts.length, 1);
    const fuzzyFts = db.ftsSearch('Doc', 'body', 'quantizd', { fuzzyMaxDistance: 2 });
    assert.ok(fuzzyFts.length >= 1);
  } finally {
    await db.close();
  }
});

test('Personalized PageRank (API + CALL algo.ppr) and GraphRAG retrieveContext (API + CALL db.retrieveContext)', async () => {
  const db = await LatticeDatabase.open(':memory:');
  try {
    db.createNodeFtsIndex('Memory', 'text');
    db.createNodeVectorIndex('Memory', 'vec', 32);

    db.exec(`
      CREATE (m1:Memory {title: 'WAL Durability', text: 'Write-ahead log replays committed frames after crash'})-[:RELATES_TO]->(bridge:Concept {name: 'Crash Consistency'}),
             (m2:Memory {title: 'Checkpoint Truncation', text: 'Checkpoints fold WAL frames into B+Tree pages'})-[:RELATES_TO]->(bridge);
      MATCH (m:Memory) SET m.vec = hashEmbed(m.text, 32);
    `);

    const seedRows = db.query(`MATCH (m:Memory) RETURN id(m) AS id ORDER BY m.title`);
    const seedIds = seedRows.rows.map((r) => r.id);
    assert.equal(seedIds.length, 2);

    // 1. Direct API personalizedPageRank
    const pprNodes = db.personalizedPageRank(seedIds, {
      damping: 0.85,
      maxHops: 2,
      penalizeHubs: true,
    });
    assert.equal(pprNodes.length, 3);
    assert.ok(pprNodes.some((n) => !n.isSeed && n.hop === 1));

    // 2. Cypher CALL algo.ppr
    const cypherPpr = db.query(
      `MATCH (m:Memory)
       WITH collect(m) AS seeds
       CALL algo.ppr(seeds, {damping: 0.85, max_hops: 2, penalize_hubs: true})
       YIELD nodeId, score, hop, isSeed
       RETURN nodeId, score, hop, isSeed
       ORDER BY score DESC`
    );
    assert.equal(cypherPpr.rows.length, 3);
    assert.ok(cypherPpr.rows.some((r) => r.isSeed === false && r.hop === 1n));

    // 3. Direct API retrieveContext
    const ctx = db.retrieveContext({
      query: 'write-ahead log crash frames',
      useHashEmbed: true,
      maxHops: 2,
      maxNodes: 10,
      maxTokens: 1000,
    });
    assert.ok(ctx.nodes.length >= 2);
    assert.ok(ctx.edges.length >= 1);
    assert.ok(ctx.text.includes('WAL Durability'));
    assert.ok(ctx.estimatedTokens > 0);

    // 4. Cypher CALL db.retrieveContext
    const cypherCtx = db.query(
      `CALL db.retrieveContext('write-ahead log crash', {max_hops: 2, max_nodes: 10, use_hash_embed: true})
       YIELD rank, nodeId, score, hop, isSeed, renderedText, estimatedTokens
       RETURN rank, nodeId, score, hop, isSeed, estimatedTokens
       ORDER BY rank ASC`
    );
    assert.ok(cypherCtx.rows.length >= 2);
    assert.equal(cypherCtx.rows[0].rank, 1n);

    // 5. Temporal AS OF + EXPLAIN + PROFILE
    db.exec(`
      CREATE (eng:Engineer {name: 'Alice'})-[:LEADS {valid_from: '2024-01-01', valid_to: '2025-01-01'}]->(t:Team {name: 'Core'}),
             (ben:Engineer {name: 'Ben'})-[:LEADS {valid_from: '2025-01-01'}]->(t);
    `);
    const asOf2024 = db.query(
      `MATCH (e:Engineer)-[:LEADS]->(t:Team) AS OF '2024-06-01' RETURN e.name AS lead`
    );
    assert.deepEqual(asOf2024.rows, [{ lead: 'Alice' }]);

    const asOf2026 = db.query(
      `MATCH (e:Engineer)-[:LEADS]->(t:Team) AS OF '2026-06-01' RETURN e.name AS lead`
    );
    assert.deepEqual(asOf2026.rows, [{ lead: 'Ben' }]);

    const profile = db.query(`PROFILE MATCH (m:Memory) WHERE m.text @@ 'WAL' RETURN m.title`);
    assert.deepEqual(profile.columns, ['operator', 'details', 'rows', 'elapsed_us']);
    assert.ok(profile.rows.length >= 1);
  } finally {
    await db.close();
  }
});

test('Copy-on-Write fork(), structural diff(), 3-way ACID mergeFork(), and serialize()/deserialize()', async () => {
  const db = await LatticeDatabase.open(':memory:');
  try {
    db.exec(`
      CREATE (a:Topic {name: 'GraphRAG', version: 1})-[:USES]->(b:Topic {name: 'HNSW', version: 1});
    `);

    const branch = db.fork();
    try {
      assert.equal(branch.diff(db).is_empty, true);

      // Concurrent write on main allocates overlapping node IDs
      db.exec(`CREATE (:Topic {name: 'MainOnly', version: 1})`);

      // Isolated speculative mutations on CoW branch
      branch.exec(`
        MATCH (t:Topic {name: 'GraphRAG'}) SET t.version = 2;
        MATCH (h:Topic {name: 'HNSW'}) CREATE (h)-[:ACCELERATED_BY]->(:Topic {name: 'WASM SIMD128', version: 1});
      `);

      // Main database does not see branch edits before merge
      const mainBefore = db.query(`MATCH (t:Topic {name: 'GraphRAG'}) RETURN t.version AS v`);
      assert.equal(mainBefore.rows[0].v, 1n);

      const delta = branch.diff(db);
      assert.equal(delta.is_empty, false);
      assert.equal(delta.summary.nodes_added, 1);
      assert.equal(delta.summary.nodes_modified, 1);
      assert.equal(delta.summary.edges_added, 1);

      const mergeStats = db.mergeFork(branch);
      assert.equal(mergeStats.nodesAdded, 1n);
      assert.equal(mergeStats.nodesModified, 1n);
      assert.equal(mergeStats.edgesAdded, 1n);
    } finally {
      await branch.close();
    }

    const allTopics = db.query(`MATCH (t:Topic) RETURN t.name AS name ORDER BY name`);
    assert.deepEqual(
      allTopics.rows.map((r) => r.name),
      ['GraphRAG', 'HNSW', 'MainOnly', 'WASM SIMD128']
    );

    // Serialize binary .ltdb image and deserialize into a fresh database
    const snapshotBytes = db.serialize();
    assert.ok(snapshotBytes instanceof Uint8Array);
    assert.ok(snapshotBytes.byteLength >= 4096);

    const restored = await LatticeDatabase.deserialize(snapshotBytes);
    try {
      const check = restored.query(
        `MATCH (h:Topic {name: 'HNSW'})-[:ACCELERATED_BY]->(w:Topic) RETURN w.name AS target`
      );
      assert.deepEqual(check.rows, [{ target: 'WASM SIMD128' }]);
    } finally {
      await restored.close();
    }
  } finally {
    await db.close();
  }
});

test('WASI virtual filesystem WAL durability + Memory, OPFS, and IndexedDB persistence adapters', async () => {
  // 1. Direct WASI virtual filesystem with WAL + checkpoint + reopen
  const customVfs = new VirtualFileSystem();
  const db1 = await LatticeDatabase.open('vault/notes.ltdb', { vfs: customVfs });
  db1.createNodeFtsIndex('Note', 'text');
  db1.exec(`
    CREATE (:Note {title: 'First', text: 'Stored in WASI virtual filesystem with WAL'});
    CREATE (:Note {title: 'Second', text: 'Survives close and reopen'});
  `);
  assert.equal(customVfs.exists('vault/notes.ltdb'), true);
  assert.equal(customVfs.exists('vault/notes.ltdb-wal'), true);
  const ckpt = db1.checkpoint('truncate');
  assert.equal(ckpt.walTruncated, true);
  await db1.close();

  // Reopen with create: false on the same VFS
  const db2 = await LatticeDatabase.open('vault/notes.ltdb', {
    vfs: customVfs,
    create: false,
    readOnly: true,
  });
  const reopenedRows = db2.query(
    `MATCH (n:Note) WHERE n.text @@ 'filesystem OR reopen' RETURN count(n) AS cnt`
  );
  assert.equal(reopenedRows.rows[0].cnt, 2n);
  await db2.close();

  // Opening missing file with create: false throws NotFound
  await assert.rejects(
    () => LatticeDatabase.open('nonexistent.ltdb', { vfs: customVfs, create: false }),
    (err) => err instanceof LatticeError && err.code === LatticeErrorCode.NotFound
  );

  // 2. Cold-reload persistence across isolated WASM runtimes via MemoryStorageAdapter
  const memStorage = new MemoryStorageAdapter();
  const sessionA = await LatticeDatabase.open('agent.ltdb', {
    storage: memStorage,
    isolated: true,
  });
  sessionA.exec(`CREATE (:Checkpoint {step: 42, status: 'durable'})`);
  await sessionA.persist();
  await sessionA.close();
  assert.equal(await memStorage.exists('agent.ltdb'), true);

  // Brand-new isolated WASM instance + empty VFS hydrates strictly from memStorage
  const sessionB = await LatticeDatabase.open('agent.ltdb', {
    storage: memStorage,
    isolated: true,
    create: false,
  });
  const restored = sessionB.query(`MATCH (c:Checkpoint) RETURN c.step AS step, c.status AS status`);
  assert.deepEqual(restored.rows, [{ step: 42n, status: 'durable' }]);
  await sessionB.close();

  // 3. OpfsStorageAdapter verification (both async createWritable & WebWorker SyncAccessHandle)
  for (const mode of ['writable', 'sync'] ) {
    const opfsBacking = new Map();
    const makeMockDir = (prefix = '') => ({
      async getDirectoryHandle(name, opts) {
        const sub = prefix ? `${prefix}/${name}` : name;
        if (!opfsBacking.has(`dir:${sub}`)) {
          if (!opts?.create) {
            const e = new Error('Directory not found');
            e.name = 'NotFoundError';
            throw e;
          }
          opfsBacking.set(`dir:${sub}`, true);
        }
        return makeMockDir(sub);
      },
      async getFileHandle(name, opts) {
        const key = prefix ? `${prefix}/${name}` : name;
        if (!opfsBacking.has(`file:${key}`)) {
          if (!opts?.create) {
            const e = new Error('File not found');
            e.name = 'NotFoundError';
            throw e;
          }
          opfsBacking.set(`file:${key}`, new Uint8Array(0));
        }
        const handle = {
          async getFile() {
            const b = opfsBacking.get(`file:${key}`);
            return {
              size: b.byteLength,
              async arrayBuffer() {
                return b.slice().buffer;
              },
            };
          },
        };
        if (mode === 'writable') {
          handle.createWritable = async () => {
            let pending = new Uint8Array(0);
            return {
              async write(data) {
                pending = data.slice();
              },
              async close() {
                opfsBacking.set(`file:${key}`, pending);
              },
            };
          };
        } else {
          handle.createSyncAccessHandle = async () => ({
            truncate(sz) {
              const cur = opfsBacking.get(`file:${key}`);
              opfsBacking.set(`file:${key}`, cur.slice(0, sz));
            },
            write(buf, writeOpts) {
              const at = writeOpts?.at ?? 0;
              const cur = opfsBacking.get(`file:${key}`);
              const out = new Uint8Array(Math.max(cur.byteLength, at + buf.byteLength));
              out.set(cur);
              out.set(buf, at);
              opfsBacking.set(`file:${key}`, out);
              return buf.byteLength;
            },
            flush() {},
            close() {},
          });
        }
        return handle;
      },
      async removeEntry(name) {
        const key = prefix ? `${prefix}/${name}` : name;
        opfsBacking.delete(`file:${key}`);
      },
    });

    const opfs = new OpfsStorageAdapter({
      directory: 'browser-vault',
      getDirectory: async () => makeMockDir(),
    });

    const opfsDb1 = await LatticeDatabase.open('opfs-notes.ltdb', {
      storage: opfs,
      isolated: true,
    });
    opfsDb1.exec(`CREATE (:BrowserNote {mode: '${mode}'})`);
    await opfsDb1.persist();
    await opfsDb1.close();

    const opfsDb2 = await LatticeDatabase.open('opfs-notes.ltdb', {
      storage: opfs,
      isolated: true,
      create: false,
    });
    const opfsCheck = opfsDb2.query(`MATCH (n:BrowserNote) RETURN n.mode AS mode`);
    assert.deepEqual(opfsCheck.rows, [{ mode }]);
    await opfsDb2.close();
  }

  // 4. IndexedDBStorageAdapter verification with mock IDBFactory
  const idbMap = new Map();
  const mockIdbFactory = {
    open() {
      const req = { result: null, error: null, onupgradeneeded: null, onsuccess: null, onerror: null };
      queueMicrotask(() => {
        const dbObj = {
          objectStoreNames: { contains: () => true },
          createObjectStore() {},
          close() {},
          transaction() {
            const tx = { oncomplete: null, onerror: null, onabort: null, error: null };
            const store = {
              get(k) {
                const r = { result: idbMap.get(k), onsuccess: null, onerror: null };
                queueMicrotask(() => {
                  r.onsuccess?.();
                  tx.oncomplete?.();
                });
                return r;
              },
              put(v, k) {
                idbMap.set(k, v);
                queueMicrotask(() => tx.oncomplete?.());
              },
              delete(k) {
                idbMap.delete(k);
                queueMicrotask(() => tx.oncomplete?.());
              },
              count(k) {
                const r = { result: idbMap.has(k) ? 1 : 0, onsuccess: null, onerror: null };
                queueMicrotask(() => {
                  r.onsuccess?.();
                  tx.oncomplete?.();
                });
                return r;
              },
              getAllKeys() {
                const r = { result: [...idbMap.keys()], onsuccess: null, onerror: null };
                queueMicrotask(() => {
                  r.onsuccess?.();
                  tx.oncomplete?.();
                });
                return r;
              },
            };
            tx.objectStore = () => store;
            return tx;
          },
        };
        req.result = dbObj;
        req.onupgradeneeded?.();
        req.onsuccess?.();
      });
      return req;
    },
  };

  const idbStorage = new IndexedDBStorageAdapter({ indexedDB: mockIdbFactory });
  const idbDb1 = await LatticeDatabase.open('idb.ltdb', { storage: idbStorage, isolated: true });
  idbDb1.exec(`CREATE (:IdbItem {label: 'persisted-in-idb'})`);
  await idbDb1.close(); // close() flushes automatically when storage is attached

  assert.equal(await idbStorage.exists('idb.ltdb'), true);
  const idbDb2 = await LatticeDatabase.open('idb.ltdb', {
    storage: idbStorage,
    isolated: true,
    create: false,
  });
  const idbRows = idbDb2.query(`MATCH (i:IdbItem) RETURN i.label AS label`);
  assert.deepEqual(idbRows.rows, [{ label: 'persisted-in-idb' }]);
  await idbDb2.close();
});

test('website/playground.html presets & website/index.html WASM links execute cleanly', async () => {
  const fs = await import('node:fs');
  const path = await import('node:path');
  const { fileURLToPath } = await import('node:url');

  const here = path.dirname(fileURLToPath(import.meta.url));
  const repoRoot = path.resolve(here, '..', '..', '..');
  const indexHtml = fs.readFileSync(path.join(repoRoot, 'website', 'index.html'), 'utf8');
  const playgroundHtml = fs.readFileSync(path.join(repoRoot, 'website', 'playground.html'), 'utf8');

  assert.ok(indexHtml.includes('Try Live in Browser (WASM)'));
  assert.ok(indexHtml.includes('@hajewski/latticedb-wasm'));
  assert.ok(indexHtml.includes('./playground.html'));

  assert.ok(playgroundHtml.includes('CALL algo.ppr'));
  assert.ok(playgroundHtml.includes("AS OF '2024-08-01'"));
  assert.ok(playgroundHtml.includes('id="btn-profile"'));
  assert.ok(playgroundHtml.includes('id="btn-explain"'));

  // Execute the playground browser runtime directly against the staged lattice.wasm binary
  const { LatticeWasmEngine } = await import('../../../website/assets/lattice-wasm.js');
  const wasmBytes = fs.readFileSync(path.join(here, '..', 'wasm', 'lattice.wasm'));
  const engine = await LatticeWasmEngine.load(wasmBytes);
  assert.equal(engine.version(), pkg.version);

  const db = engine.openMemory({ enableVectors: false });
  try {
    db.createNodeFtsIndex('Memory', 'text');
    db.createNodeVectorIndex('Memory', 'vec', 64);
    db.createNodePropertyIndex('Entity', 'name');
    const createRes = db.query(`
      CREATE (ag:Agent {name: 'Atlas', role: 'Systems Architect'}),
             (e1:Entity {name: 'ARIES Recovery', domain: 'Storage'}),
             (e2:Entity {name: 'Two-Tier HNSW', domain: 'Vector'}),
             (e3:Entity {name: 'Personalized PageRank', domain: 'GraphRAG'}),
             (m1:Memory {title: 'WAL Checksums', text: 'ARIES write-ahead log replays committed frames', valid_from: 1710000000000}),
             (m2:Memory {title: 'SQ8 Quantization', text: 'Two-tier HNSW traverses SQ8 8-bit vectors', valid_from: 1720000000000}),
             (m3:Memory {title: 'Forward-Push PPR', text: 'Personalized PageRank expands BM25 and vector seeds', valid_from: 1730000000000}),
             (m1)-[:MENTIONS]->(e1),
             (m2)-[:MENTIONS]->(e2),
             (m3)-[:MENTIONS]->(e3),
             (m3)-[:CONNECTS_WITH]->(e2)
    `);
    assert.equal(createRes.ok, true);
    assert.equal(db.query('MATCH (m:Memory) SET m.vec = hashEmbed(m.text, 64)').ok, true);

    const hybrid = db.query(`
      MATCH (m:Memory)-[:MENTIONS]->(e:Entity)
      WHERE m.text @@ 'HNSW OR PageRank'
      RETURN m.title AS memory, e.name AS entity, m.vec <=> hashEmbed('SQ8 vector search graph', 64) AS vec_dist
      ORDER BY vec_dist ASC
    `);
    assert.equal(hybrid.ok, true);
    assert.equal(hybrid.row_count, 2);

    const ppr = db.query(`
      MATCH (seed:Memory)
      WHERE seed.text @@ 'PageRank OR HNSW'
      WITH collect(seed) AS seeds
      CALL algo.ppr(seeds, {damping: 0.85, max_hops: 2, penalize_hubs: true})
      YIELD node, score, hop, isSeed
      RETURN node, score, hop, isSeed
      ORDER BY score DESC
    `);
    assert.equal(ppr.ok, true);
    assert.ok(ppr.row_count >= 3);

    const temporal = db.query(`
      MATCH (m:Memory)-[:MENTIONS]->(e:Entity)
      AS OF '2024-08-01'
      RETURN m.title AS known_by_aug_2024, e.name AS concept
    `);
    assert.equal(temporal.ok, true);
    assert.equal(temporal.row_count, 2);

    const profile = db.query(`
      PROFILE MATCH (m:Memory)-[:MENTIONS]->(e:Entity)
      WHERE m.text @@ 'HNSW OR PageRank'
      RETURN m.title AS memory, e.name AS entity
    `);
    assert.equal(profile.ok, true);
    assert.deepEqual(profile.columns, ['operator', 'details', 'rows', 'elapsed_us']);

    const snap = db.graphSnapshot(100);
    assert.equal(snap.node_count, 7);
  } finally {
    db.close();
  }
});

test('Hierarchical Leiden refreshHierarchy(), setCommunitySummary(), and Global GraphRAG retrieveContext()', async () => {
  const db = await LatticeDatabase.open(':memory:');
  try {
    db.createNodeFtsIndex('Service', 'description');

    // Two dense service cliques bridged by a single edge
    db.exec(`
      CREATE (a1:Service {name: 'AuthGateway', description: 'OAuth2 login gateway and token validation'}),
             (a2:Service {name: 'JwtSigner', description: 'Signs Ed25519 JWT access tokens'}),
             (a3:Service {name: 'MfaChallenge', description: 'WebAuthn passkey and TOTP verification'}),
             (a4:Service {name: 'SessionStore', description: 'Revocable session state store'}),
             (b1:Service {name: 'LedgerCore', description: 'Double-entry ledger journal postings'}),
             (b2:Service {name: 'StripeAdapter', description: 'Payment capture and webhook settlement'}),
             (b3:Service {name: 'TaxEngine', description: 'Jurisdiction VAT and sales tax calculation'}),
             (b4:Service {name: 'PayoutWorker', description: 'Automated merchant ACH settlement payouts'}),
             (a1)-[:CALLS]->(a2), (a2)-[:CALLS]->(a1),
             (a1)-[:CALLS]->(a3), (a3)-[:CALLS]->(a4),
             (a2)-[:CALLS]->(a4), (a4)-[:CALLS]->(a1),
             (b1)-[:CALLS]->(b2), (b2)-[:CALLS]->(b1),
             (b1)-[:CALLS]->(b3), (b3)-[:CALLS]->(b4),
             (b2)-[:CALLS]->(b4), (b4)-[:CALLS]->(b1),
             (a1)-[:CALLS]->(b2);
    `);

    const stats1 = db.refreshHierarchy({
      levels: 2,
      baseResolution: 1.0,
      resolutionScale: 0.35,
    });
    assert.ok(stats1.levelsBuilt >= 1);
    assert.ok(stats1.communitiesCreated >= 2);
    assert.equal(stats1.communitiesUpdated, 0);
    assert.equal(stats1.communitiesUnchanged, 0);
    assert.equal(stats1.communitiesRemoved, 0);
    assert.ok(stats1.modularity > 0.2);

    const comms = db.query(`
      MATCH (c:Community)
      RETURN id(c) AS id, c.level AS level, c.extractive_summary AS extractive, c.dirty AS dirty
      ORDER BY level DESC, id ASC
    `);
    assert.equal(comms.rows.length, stats1.communitiesCreated);

    let ledgerCommunityId = null;
    for (const row of comms.rows) {
      assert.equal(row.dirty, true);
      if (String(row.extractive).includes('LedgerCore') && ledgerCommunityId === null) {
        ledgerCommunityId = row.id;
        db.setCommunitySummary(
          row.id,
          'Financial Settlement Architecture: double-entry ledger accounting, PCI payment capture, tax compliance, and merchant payout orchestration.'
        );
      } else {
        db.setCommunitySummary(row.id, `Curated architectural summary for community ${row.id}`);
      }
    }
    assert.notEqual(ledgerCommunityId, null);

    // Zero-mutation refresh skips all unchanged communities and preserves custom summaries
    const stats2 = db.refreshHierarchy({
      levels: 2,
      baseResolution: 1.0,
      resolutionScale: 0.35,
    });
    assert.equal(stats2.communitiesUnchanged, stats1.communitiesCreated);
    assert.equal(stats2.communitiesCreated, 0);
    assert.equal(stats2.communitiesUpdated, 0);

    const cleanCheck = db.query(
      `MATCH (c:Community) WHERE id(c) = $cid RETURN c.dirty AS dirty, c.summary AS summary`,
      { cid: ledgerCommunityId }
    );
    assert.equal(cleanCheck.rows[0].dirty, false);
    assert.ok(String(cleanCheck.rows[0].summary).includes('Financial Settlement Architecture'));

    // Global GraphRAG retrieveContext blends Global :Community themes with concrete entities
    const ctx = db.retrieveContext({
      query: 'Financial Settlement Architecture merchant payout orchestration',
      maxNodes: 6,
      maxTokens: 1200,
    });
    assert.ok(ctx.text.includes('=== Global Community Themes ==='));
    assert.ok(ctx.text.includes('Financial Settlement Architecture'));
    assert.ok(ctx.nodes.length > 0);
  } finally {
    await db.close();
  }
});

test('Incremental LSM1/LSD1 snapshotManifest, snapshotDiff, snapshotInspectDelta, snapshotApplyBytes, and deserialize()', async () => {
  const db = await LatticeDatabase.open(':memory:');
  try {
    // Seed enough nodes so the database spans multiple 4 KB pages
    for (let i = 0; i < 60; i++) {
      db.query(`CREATE (:Record {idx: $idx, payload: $payload})`, {
        idx: i,
        payload: `record-${i}-${'x'.repeat(160)}`,
      });
    }

    const v1Bytes = db.serialize();
    const v1Manifest = db.snapshotManifest();
    const v1ManifestFromBytes = snapshotManifestBytes(v1Bytes);
    assert.deepEqual(v1ManifestFromBytes, v1Manifest);
    assert.deepEqual(LatticeDatabase.snapshotManifestBytes(v1Bytes), v1Manifest);

    // Bootstrap delta (no base manifest) reconstructs v1Bytes from empty base
    const bootDelta = db.snapshotDiff();
    const bootInfo = snapshotInspectDelta(bootDelta);
    assert.equal(bootInfo.isEncrypted, false);
    assert.equal(bootInfo.isBootstrap, true);
    assert.equal(bootInfo.blockSize, 4096);
    assert.equal(bootInfo.baseBlocks, 0);
    assert.ok(bootInfo.targetBlocks >= 4);
    assert.equal(bootInfo.changedBlocks, bootInfo.targetBlocks);
    assert.equal(bootInfo.dbId.byteLength, 16);
    assert.equal(bootInfo.deltaBytes, BigInt(bootDelta.byteLength));
    assert.equal(bootInfo.targetFileBytes, BigInt(v1Bytes.byteLength));
    const bootPatched = snapshotApplyBytes(null, bootDelta);
    assert.deepEqual(bootPatched, v1Bytes);

    // Small v2 mutation touches only a subset of pages
    db.query(`MATCH (r:Record {idx: 7}) SET r.payload = 'updated-v2-payload', r.version = 2`);
    db.query(`CREATE (:Record {idx: 60, payload: 'newly-appended-v2-record', version: 2})`);

    const v2Bytes = db.serialize();
    const incDelta = db.snapshotDiff(v1Manifest);
    const incDeltaFromBytes = snapshotDiffBytes(v1Manifest, v2Bytes);
    assert.deepEqual(incDeltaFromBytes, incDelta);

    const info = LatticeDatabase.snapshotInspectDelta(incDelta);
    assert.equal(info.isEncrypted, false);
    assert.equal(info.isBootstrap, false);
    assert.equal(info.blockSize, 4096);
    assert.ok(info.changedBlocks > 0);
    assert.ok(info.changedBlocks < info.targetBlocks);
    assert.ok(info.unchangedBlocks > 0);
    assert.equal(info.changedBlocks + info.unchangedBlocks, info.targetBlocks);
    assert.equal(info.deltaBytes, BigInt(incDelta.byteLength));
    assert.equal(info.targetFileBytes, BigInt(v2Bytes.byteLength));
    assert.ok(info.expectedTargetCrc32c !== 0);
    assert.ok(info.deltaCrc32c !== 0);
    assert.ok(info.savingsRatio > 0);

    // Apply incremental LSD1 delta onto v1Bytes and verify byte-exact match + deserialize()
    const patchedV2 = LatticeDatabase.snapshotApplyBytes(v1Bytes, incDelta);
    assert.deepEqual(patchedV2, v2Bytes);

    const replica = await LatticeDatabase.deserialize(patchedV2);
    try {
      const countRes = replica.query(`MATCH (r:Record) RETURN count(r) AS total`);
      assert.equal(countRes.rows[0].total, 61n);

      const updatedRes = replica.query(
        `MATCH (r:Record {idx: 7}) RETURN r.payload AS payload, r.version AS version`
      );
      assert.deepEqual(updatedRes.rows, [{ payload: 'updated-v2-payload', version: 2n }]);
    } finally {
      await replica.close();
    }
  } finally {
    await db.close();
  }
});

test('content-addressed blobs and zero-copy spans across wasm32 ABI and LPR1 wire format', async () => {
  const db = await LatticeDatabase.open(':memory:');
  try {
    db.createNodeFtsIndex('Chunk', 'body');

    const docText =
      '# WASM Blobs\n' +
      'Zero-copy spans reference BLAKE3-deduplicated blobs in WebAssembly.\n' +
      '## Ranged\n' +
      'Subspan slicing shares one underlying blob id.\n';
    const sec1 = 'Zero-copy spans reference BLAKE3-deduplicated blobs in WebAssembly.';
    const sec2 = 'Subspan slicing shares one underlying blob id.';

    const created = db.query(
      `CREATE (d:Doc {content: blob($doc)}),
              (c1:Chunk {idx: 1, body: subspan(d.content, $off1, $len1)}),
              (c2:Chunk {idx: 2, body: subspan(d.content, $off2, $len2)})
       RETURN d.content AS doc_span, c1.body AS sp1, c2.body AS sp2`,
      {
        doc: docText,
        off1: docText.indexOf(sec1),
        len1: sec1.length,
        off2: docText.indexOf(sec2),
        len2: sec2.length,
      }
    );
    assert.equal(created.rows.length, 1);
    const { doc_span: docSpan, sp1, sp2 } = created.rows[0];
    assert.ok(docSpan instanceof Span);
    assert.ok(sp1 instanceof Span);
    assert.ok(sp2 instanceof Span);
    assert.equal(docSpan.blobId, sp1.blobId);
    assert.equal(docSpan.blobId, sp2.blobId);

    const ftsRes = db.query(
      `MATCH (c:Chunk)
       WHERE c.body @@ 'BLAKE3'
       RETURN c.idx AS idx, c.body AS sp, byte_size(c.body) AS sz, text(c.body) AS txt`
    );
    assert.equal(ftsRes.rows.length, 1);
    assert.equal(ftsRes.rows[0].idx, 1n);
    assert.ok(ftsRes.rows[0].sp instanceof Span);
    assert.equal(ftsRes.rows[0].sp.equals(sp1), true);
    assert.equal(ftsRes.rows[0].sz, BigInt(sec1.length));
    assert.equal(ftsRes.rows[0].txt, sec1);

    // Bind Span back across 32-bit wasm32 lattice_query_param ABI!
    const boundRes = db.query(`RETURN $sp AS sp, text(subspan($sp, 0, 7)) AS head`, {
      sp: sp2,
    });
    assert.equal(boundRes.rows[0].sp.equals(sp2), true);
    assert.equal(boundRes.rows[0].head, 'Subspan');

    assert.throws(
      () => db.query(`MATCH (c:Chunk) WHERE c.body CONTAINS 'BLAKE3' RETURN c`),
      (err) => err instanceof LatticeQueryError && err.message.includes('text(')
    );

    const gc = db.blobsGc();
    assert.equal(typeof gc.chunksCompacted, 'number');
    assert.equal(typeof gc.bytesReclaimed, 'number');
  } finally {
    await db.close();
  }
});

test('FTS identifier sub-tokenization, stemming, and preset=code trigrams', async () => {
  const db = await LatticeDatabase.open(':memory:');
  try {
    db.createNodeFtsIndex('Symbol', 'qname', { preset: 'code' });
    db.createNodeFtsIndex('Symbol', 'doc');

    db.query(`
      CREATE (:Symbol {qname: 'api_purchaseorder_2', doc: 'Validate and persist purchase orders'}),
             (:Symbol {qname: 'cord_murder_helper', doc: 'Unrelated trigram collision distractor'})
    `);

    const res = db.query(
      `MATCH (s:Symbol) WHERE s.qname @@ 'order' AND s.doc @@ 'purchasing' RETURN s.qname AS q`
    );
    assert.equal(res.rows.length, 1);
    assert.equal(res.rows[0].q, 'api_purchaseorder_2');
  } finally {
    await db.close();
  }
});



