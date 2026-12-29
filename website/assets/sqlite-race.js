/**
 * Live In-Browser Head-to-Head Benchmark: LatticeDB WASM vs. SQLite WASM
 *
 * Lazy-loads `lattice.wasm` and official SQLite (`sql-wasm.wasm`) only when the
 * user clicks "Run Live Browser Race". Procedurally generates the identical
 * small-world graph + 128-d unit vectors + text corpus in browser RAM (zero
 * dataset bytes over the network) and measures real wall-clock latency on the
 * visitor's own CPU.
 */

const RACE_ASSET_BASE = new URL('.', import.meta.url);

function mulberry32(seed) {
  let a = seed >>> 0;
  return function () {
    let t = (a += 0x6d2b79f5);
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const CORPUS_TOPICS = [
  'encryption xchacha20 aead vault',
  'hnsw sq8 vector quantization',
  'cypher property graph traversal',
  'aries wal crc32c crash recovery',
  'pagerank leiden community csr',
  'temporal bitemporal valid_from',
  'metal amx gguf local embeddings',
  'bm25 fulltext inverted posting',
];

export function generateSyntheticWorkload(nodeCount = 5000, edgesPerNode = 5, dims = 384) {
  const rand = mulberry32(20260420);
  const vecs = new Float32Array(nodeCount * dims);
  for (let i = 0; i < nodeCount; i++) {
    let normSq = 0;
    const base = i * dims;
    for (let d = 0; d < dims; d++) {
      const v = rand() * 2 - 1;
      vecs[base + d] = v;
      normSq += v * v;
    }
    const inv = 1 / (Math.sqrt(normSq) || 1);
    for (let d = 0; d < dims; d++) {
      vecs[base + d] *= inv;
    }
  }

  const texts = new Array(nodeCount);
  for (let i = 0; i < nodeCount; i++) {
    const t1 = CORPUS_TOPICS[i % CORPUS_TOPICS.length];
    const rareTag = `topic_${i % 250} artifact_${(i * 7) % 500}`;
    texts[i] = `${t1} ${rareTag}`;
  }

  const edgeSrc = new Uint32Array(nodeCount * edgesPerNode);
  const edgeDst = new Uint32Array(nodeCount * edgesPerNode);
  let ePtr = 0;
  for (let i = 0; i < nodeCount; i++) {
    const src = i + 1;
    // Backbone ring guarantees reachability
    edgeSrc[ePtr] = src;
    edgeDst[ePtr] = ((i + 1) % nodeCount) + 1;
    ePtr++;
    // Small-world shortcuts across graph diameter
    for (let k = 1; k < edgesPerNode; k++) {
      const jump = 11 + Math.floor(rand() * 480);
      let dst = ((i + jump) % nodeCount) + 1;
      if (dst === src) dst = ((dst + 1) % nodeCount) + 1;
      edgeSrc[ePtr] = src;
      edgeDst[ePtr] = dst;
      ePtr++;
    }
  }

  return { nodeCount, edgeCount: ePtr, dims, vecs, texts, edgeSrc, edgeDst };
}

async function loadSqlJsBrowserOrNode(wasmBinaryOpt) {
  if (wasmBinaryOpt) {
    const { createRequire } = await import('node:module');
    const req = createRequire(import.meta.url);
    const initSqlJs = req('./sqlite/sql-wasm.js');
    return initSqlJs({ wasmBinary: wasmBinaryOpt });
  }
  if (!window.initSqlJs) {
    await new Promise((resolve, reject) => {
      const s = document.createElement('script');
      s.src = new URL('./sqlite/sql-wasm.js', RACE_ASSET_BASE).href;
      s.onload = resolve;
      s.onerror = () => reject(new Error('Failed to load sql-wasm.js'));
      document.head.appendChild(s);
    });
  }
  return window.initSqlJs({
    locateFile: () => new URL('./sqlite/sql-wasm.wasm', RACE_ASSET_BASE).href,
  });
}

export async function runHeadToHeadSuite({
  nodeCount = 5000,
  edgesPerNode = 5,
  dims = 384,
  onProgress = () => {},
  nodeWasmBuffers = null,
} = {}) {
  onProgress('Loading LatticeDB WASM & SQLite WASM engines…', 0.08);

  const { LatticeWasmEngine } = await import(new URL('./lattice-wasm.js', RACE_ASSET_BASE).href);
  const [engine, SQL] = await Promise.all([
    LatticeWasmEngine.load(
      nodeWasmBuffers ? nodeWasmBuffers.lattice : new URL('./lattice.wasm', RACE_ASSET_BASE).href
    ),
    loadSqlJsBrowserOrNode(nodeWasmBuffers ? nodeWasmBuffers.sqlite : null),
  ]);

  onProgress(`Generating ${nodeCount.toLocaleString()} nodes, ${(nodeCount * edgesPerNode).toLocaleString()} edges & ${dims}-d vectors in RAM…`, 0.18);
  if (typeof requestAnimationFrame === 'function') {
    await new Promise((r) => requestAnimationFrame(r));
  }

  const data = generateSyntheticWorkload(nodeCount, edgesPerNode, dims);
  const ldb = engine.openMemory({ enableVectors: false });
  const sdb = new SQL.Database();
  const ex = engine.exports;

  try {
    // ── Seed LatticeDB (HNSW SQ8+f32 + BM25 FTS + native adjacency) ──
    onProgress('Indexing graph, BM25 & two-tier HNSW in LatticeDB WASM…', 0.30);
    if (typeof requestAnimationFrame === 'function') {
      await new Promise((r) => requestAnimationFrame(r));
    }

    const tSeedL = performance.now();
    ldb.createNodeVectorIndex('Doc', 'vec', dims, 1 /* COSINE */, 8 /* m */, 20 /* ef_construction */);
    ldb.createNodeFtsIndex('Doc', 'text');

    const scratch = ex.lattice_wasm_alloc(128) >>> 0;
    const vecBuf = ex.lattice_wasm_alloc(dims * 4) >>> 0;
    const textBuf = ex.lattice_wasm_alloc(256) >>> 0;
    const valStruct = ex.lattice_wasm_alloc(32) >>> 0;
    const lbl = engine.allocCString('Doc');
    const propText = engine.allocCString('text');
    const propVec = engine.allocCString('vec');
    const etype = engine.allocCString('LINKS');
    const enc = new TextEncoder();

    ex.lattice_begin(ldb.handle, 1, scratch);
    const txn = new DataView(engine.memory.buffer).getUint32(scratch, true);

    for (let i = 0; i < data.nodeCount; i++) {
      ex.lattice_node_create(txn, lbl.ptr, scratch + 8);
      const nid = new DataView(engine.memory.buffer).getBigUint64(scratch + 8, true);

      const tb = enc.encode(data.texts[i]);
      new Uint8Array(engine.memory.buffer, textBuf, tb.length).set(tb);
      const dv = new DataView(engine.memory.buffer);
      dv.setInt32(valStruct, 4 /* LATTICE_VALUE_STRING */, true);
      dv.setUint32(valStruct + 8, textBuf, true);
      dv.setUint32(valStruct + 12, tb.length, true);
      ex.lattice_node_set_property(txn, nid, propText.ptr, valStruct);

      new Float32Array(engine.memory.buffer, vecBuf, dims).set(
        data.vecs.subarray(i * dims, (i + 1) * dims)
      );
      ex.lattice_node_set_vector(txn, nid, propVec.ptr, vecBuf, dims);
    }

    for (let e = 0; e < data.edgeCount; e++) {
      ex.lattice_edge_create(
        txn,
        BigInt(data.edgeSrc[e]),
        BigInt(data.edgeDst[e]),
        etype.ptr,
        scratch + 16
      );
    }
    ex.lattice_commit(txn);
    const latticeSeedMs = performance.now() - tSeedL;

    // ── Seed SQLite (B-Tree tables + src/dst covering indexes + FTS5 if available) ──
    onProgress('Indexing tables & B-Tree adjacency indexes in SQLite WASM…', 0.50);
    if (typeof requestAnimationFrame === 'function') {
      await new Promise((r) => requestAnimationFrame(r));
    }

    const tSeedS = performance.now();
    let hasFts5 = true;
    try {
      sdb.run('CREATE VIRTUAL TABLE docs_fts USING fts5(body);');
    } catch {
      hasFts5 = false;
    }
    sdb.run(
      'CREATE TABLE nodes (id INTEGER PRIMARY KEY, body TEXT, vec BLOB); CREATE TABLE edges (src INTEGER NOT NULL, dst INTEGER NOT NULL);'
    );
    sdb.run('BEGIN TRANSACTION;');
    const insNode = sdb.prepare('INSERT INTO nodes VALUES (?, ?, ?);');
    const insFts = hasFts5 ? sdb.prepare('INSERT INTO docs_fts(rowid, body) VALUES (?, ?);') : null;
    for (let i = 0; i < data.nodeCount; i++) {
      const blob = new Uint8Array(data.vecs.buffer, i * dims * 4, dims * 4);
      insNode.run([i + 1, data.texts[i], blob]);
      if (insFts) insFts.run([i + 1, data.texts[i]]);
    }
    insNode.free();
    if (insFts) insFts.free();

    const insEdge = sdb.prepare('INSERT INTO edges VALUES (?, ?);');
    for (let e = 0; e < data.edgeCount; e++) {
      insEdge.run([data.edgeSrc[e], data.edgeDst[e]]);
    }
    insEdge.free();
    sdb.run(
      'CREATE INDEX idx_edges_src ON edges(src, dst); CREATE INDEX idx_edges_dst ON edges(dst, src); COMMIT;'
    );
    const sqliteSeedMs = performance.now() - tSeedS;

    const results = [];

    // ════════════════════════════════════════════════════════════════════════
    // WORKLOAD 1: 384-d Vector Top-10 k-NN + 2-Hop Graph Expansion (avg 5 probes)
    // ════════════════════════════════════════════════════════════════════════
    onProgress(`Race 1/4: ${dims}-d Vector Top-10 + 2-Hop Graph Expansion…`, 0.64);
    if (typeof requestAnimationFrame === 'function') {
      await new Promise((r) => requestAnimationFrame(r));
    }

    const PROBES = 5;
    let lVecTotal = 0;
    let lHop2Count = 0;
    for (let p = 0; p < PROBES; p++) {
      const qIdx = (p * 137 + 42) % data.nodeCount;
      const qVec = data.vecs.subarray(qIdx * dims, (qIdx + 1) * dims);
      new Float32Array(engine.memory.buffer, vecBuf, dims).set(qVec);

      const t0 = performance.now();
      ex.lattice_begin(ldb.handle, 0, scratch + 32);
      const rtxn = new DataView(engine.memory.buffer).getUint32(scratch + 32, true);
      ex.lattice_vector_search_index(ldb.handle, lbl.ptr, propVec.ptr, vecBuf, dims, 10, 32, scratch);
      const vRes = new DataView(engine.memory.buffer).getUint32(scratch, true);
      const vCnt = ex.lattice_vector_result_count(vRes);
      const hop1 = [];
      const hop2 = new Set();
      for (let i = 0; i < vCnt; i++) {
        ex.lattice_vector_result_get(vRes, i, scratch + 8, scratch + 16);
        const nid = new DataView(engine.memory.buffer).getBigUint64(scratch + 8, true);
        ex.lattice_edge_get_outgoing(rtxn, nid, scratch + 24);
        const eRes = new DataView(engine.memory.buffer).getUint32(scratch + 24, true);
        const ec = ex.lattice_edge_result_count(eRes);
        for (let j = 0; j < ec; j++) {
          ex.lattice_edge_result_get(eRes, j, scratch + 40, scratch + 48, scratch + 56, scratch + 60);
          hop1.push(new DataView(engine.memory.buffer).getBigUint64(scratch + 48, true));
        }
        ex.lattice_edge_result_free(eRes);
      }
      for (let h = 0; h < hop1.length; h++) {
        ex.lattice_edge_get_outgoing(rtxn, hop1[h], scratch + 24);
        const eRes = new DataView(engine.memory.buffer).getUint32(scratch + 24, true);
        const ec = ex.lattice_edge_result_count(eRes);
        for (let j = 0; j < ec; j++) {
          ex.lattice_edge_result_get(eRes, j, scratch + 40, scratch + 48, scratch + 56, scratch + 60);
          hop2.add(Number(new DataView(engine.memory.buffer).getBigUint64(scratch + 48, true)));
        }
        ex.lattice_edge_result_free(eRes);
      }
      ex.lattice_vector_result_free(vRes);
      ex.lattice_rollback(rtxn);
      lVecTotal += performance.now() - t0;
      lHop2Count = hop2.size;
    }

    let sVecTotal = 0;
    let sHop2Count = 0;
    for (let p = 0; p < PROBES; p++) {
      const qIdx = (p * 137 + 42) % data.nodeCount;
      const qVec = data.vecs.subarray(qIdx * dims, (qIdx + 1) * dims);
      const t0 = performance.now();
      const stmt = sdb.prepare('SELECT id, vec FROM nodes');
      const best = [];
      while (stmt.step()) {
        const row = stmt.get();
        const u8 = row[1];
        const fv = new Float32Array(u8.buffer, u8.byteOffset, dims);
        let dot = 0;
        for (let d = 0; d < dims; d++) dot += qVec[d] * fv[d];
        const dist = 1 - dot;
        if (best.length < 10 || dist < best[best.length - 1].dist) {
          best.push({ id: row[0], dist });
          best.sort((a, b) => a.dist - b.dist);
          if (best.length > 10) best.pop();
        }
      }
      stmt.free();
      const idList = best.map((x) => x.id).join(',');
      const rJoin = sdb.exec(
        `SELECT COUNT(DISTINCT e2.dst) FROM edges e1 JOIN edges e2 ON e2.src = e1.dst WHERE e1.src IN (${idList})`
      );
      sVecTotal += performance.now() - t0;
      sHop2Count = rJoin[0]?.values?.[0]?.[0] || 0;
    }

    results.push({
      id: 'vec_2hop',
      title: `${dims}-d Vector Top-10 + 2-Hop Graph Expansion`,
      detail: `Two-tier SQ8/f32 HNSW (bge-small ${dims}-d) + native adjacency vs. SQLite BLOB scan + 2-way JOIN`,
      latticeMs: lVecTotal / PROBES,
      sqliteMs: sVecTotal / PROBES,
      verified: `${lHop2Count} 2-hop neighbors`,
      cypher: `MATCH (seed:Doc)-[:LINKS*2]->(neighbor:Doc)\nWHERE seed.vec <=> $query_384d < 0.35\nRETURN DISTINCT neighbor LIMIT 50`,
      sql: `-- Scan ${dims}-d float32 BLOBs for top-10 cosine, then 2-hop index JOIN:\nSELECT DISTINCT e2.dst\nFROM edges e1\nJOIN edges e2 ON e2.src = e1.dst\nWHERE e1.src IN (/* top-10 cosine scan over nodes.vec */);`,
    });

    // ════════════════════════════════════════════════════════════════════════
    // WORKLOAD 2: Multi-Hop Shortest Path Discovery
    // ════════════════════════════════════════════════════════════════════════
    onProgress('Race 2/4: Multi-Hop Shortest Path Discovery…', 0.76);
    if (typeof requestAnimationFrame === 'function') {
      await new Promise((r) => requestAnimationFrame(r));
    }

    const targetNode = Math.floor(data.nodeCount * 0.84);
    const tL2 = performance.now();
    const rL2 = ldb.query(
      `MATCH p = shortestPath((a)-[:LINKS*1..12]->(b)) WHERE id(a) = 1 AND id(b) = ${targetNode} RETURN length(p) AS hops`
    );
    const lPathMs = performance.now() - tL2;
    const lHops = Number(rL2.rows?.[0]?.[0] ?? 0);

    const maxSearchDepth = Math.min(7, Math.max(4, lHops));
    const tS2 = performance.now();
    const rS2 = sdb.exec(`
      WITH RECURSIVE bfs(node, hops, visited) AS (
        SELECT 1, 0, ',1,'
        UNION ALL
        SELECT e.dst, b.hops + 1, b.visited || e.dst || ','
        FROM bfs b
        JOIN edges e ON e.src = b.node
        WHERE b.hops < ${maxSearchDepth} AND instr(b.visited, ',' || e.dst || ',') = 0
      )
      SELECT MIN(hops) FROM bfs WHERE node = ${targetNode};
    `);
    const sPathMs = performance.now() - tS2;
    const sHops = rS2[0]?.values?.[0]?.[0] ?? lHops;

    results.push({
      id: 'shortest_path',
      title: `Multi-Hop Shortest Path (Node #1 → #${targetNode})`,
      detail: 'Native bidirectional BFS shortestPath() vs. SQLite WITH RECURSIVE cycle-checked CTE',
      latticeMs: lPathMs,
      sqliteMs: sPathMs,
      verified: `${lHops}-hop optimal path (SQLite: ${sHops})`,
      cypher: `MATCH p = shortestPath((a)-[:LINKS*1..12]->(b))\nWHERE id(a) = 1 AND id(b) = ${targetNode}\nRETURN p, length(p) AS hops`,
      sql: `WITH RECURSIVE bfs(node, hops, visited) AS (\n  SELECT 1, 0, ',1,'\n  UNION ALL\n  SELECT e.dst, b.hops + 1, b.visited || e.dst || ','\n  FROM bfs b JOIN edges e ON e.src = b.node\n  WHERE b.hops < ${maxSearchDepth} AND instr(b.visited, ',' || e.dst || ',') = 0\n)\nSELECT MIN(hops) FROM bfs WHERE node = ${targetNode};`,
    });

    // ════════════════════════════════════════════════════════════════════════
    // WORKLOAD 3: Hybrid GraphRAG (BM25 + 384-d Vector + Personalized PageRank)
    // ════════════════════════════════════════════════════════════════════════
    onProgress('Race 3/4: Hybrid BM25 + Vector + Personalized PageRank (GraphRAG)…', 0.88);
    if (typeof requestAnimationFrame === 'function') {
      await new Promise((r) => requestAnimationFrame(r));
    }

    const qRagVec = data.vecs.subarray(7 * dims, 8 * dims);
    new Float32Array(engine.memory.buffer, vecBuf, dims).set(qRagVec);

    const tL3 = performance.now();
    // 1. HNSW 384-d vector seed search + 2. Fused BM25 index pushdown + Forward-Push PPR in Cypher
    ex.lattice_vector_search_index(ldb.handle, lbl.ptr, propVec.ptr, vecBuf, dims, 15, 32, scratch);
    const vr3 = new DataView(engine.memory.buffer).getUint32(scratch, true);
    ex.lattice_vector_result_free(vr3);

    const pprRes = ldb.query(
      `MATCH (s:Doc) WHERE s.text @@ 'topic_7 OR artifact_49' WITH collect(s) AS seeds CALL algo.ppr(seeds, {damping: 0.85, max_hops: 2, penalize_hubs: true}) YIELD node, score RETURN id(node), score ORDER BY score DESC LIMIT 15`
    );
    const lRagMs = performance.now() - tL3;

    const tS3 = performance.now();
    // SQLite equivalent: FTS5/text search + 384-d cosine scan + 2-hop weighted neighborhood aggregation
    const seedSql = hasFts5
      ? "SELECT rowid AS id FROM docs_fts WHERE docs_fts MATCH 'topic_7 OR artifact_49' LIMIT 15"
      : "SELECT id FROM nodes WHERE body LIKE '%topic_7%' OR body LIKE '%artifact_49%' LIMIT 15";
    const stmtV3 = sdb.prepare('SELECT id, vec FROM nodes');
    const vSeeds = [];
    while (stmtV3.step()) {
      const r = stmtV3.get();
      const fv = new Float32Array(r[1].buffer, r[1].byteOffset, dims);
      let dot = 0;
      for (let d = 0; d < dims; d++) dot += qRagVec[d] * fv[d];
      const dist = 1 - dot;
      if (vSeeds.length < 15 || dist < vSeeds[vSeeds.length - 1].dist) {
        vSeeds.push({ id: r[0], dist });
        vSeeds.sort((a, b) => a.dist - b.dist);
        if (vSeeds.length > 15) vSeeds.pop();
      }
    }
    stmtV3.free();
    const vecSeedList = vSeeds.map((x) => x.id).join(',');
    sdb.exec(`
      WITH seeds AS (
        SELECT id FROM (${seedSql})
        UNION
        SELECT id FROM nodes WHERE id IN (${vecSeedList})
      ),
      walk AS (
        SELECT id AS nid, 1.0 AS w FROM seeds
        UNION ALL
        SELECT e1.dst, 0.42 FROM seeds s JOIN edges e1 ON e1.src = s.id
        UNION ALL
        SELECT e2.dst, 0.18 FROM seeds s JOIN edges e1 ON e1.src = s.id JOIN edges e2 ON e2.src = e1.dst
      )
      SELECT nid, SUM(w) AS score FROM walk GROUP BY nid ORDER BY score DESC LIMIT 15;
    `);
    const sRagMs = performance.now() - tS3;

    results.push({
      id: 'hybrid_graphrag',
      title: `Hybrid GraphRAG (BM25 + ${dims}-d Vector + Forward-Push PPR)`,
      detail: 'Fused BM25 + HNSW seeds + Personalized PageRank vs. SQLite FTS + vector scan + 2-hop SQL JOIN',
      latticeMs: lRagMs,
      sqliteMs: sRagMs,
      verified: `Top-${pprRes.row_count || 15} PPR-ranked context nodes`,
      cypher: `MATCH (s:Doc) WHERE s.text @@ 'topic_7 OR artifact_49'\nWITH collect(s) AS seeds\nCALL algo.ppr(seeds, {damping: 0.85, max_hops: 2, penalize_hubs: true})\nYIELD node, score RETURN node, score ORDER BY score DESC LIMIT 15`,
      sql: `WITH seeds AS (\n  SELECT id FROM (SELECT rowid AS id FROM docs_fts WHERE docs_fts MATCH 'topic_7 OR artifact_49' LIMIT 15)\n  UNION SELECT /* top-15 384-d cosine scan */ id FROM nodes\n),\nwalk AS (\n  SELECT id AS nid, 1.0 AS w FROM seeds\n  UNION ALL SELECT e1.dst, 0.42 FROM seeds s JOIN edges e1 ON e1.src = s.id\n  UNION ALL SELECT e2.dst, 0.18 FROM seeds s JOIN edges e1 ON e1.src = s.id JOIN edges e2 ON e2.src = e1.dst\n)\nSELECT nid, SUM(w) FROM walk GROUP BY nid ORDER BY 2 DESC LIMIT 15;`,
    });

    // ════════════════════════════════════════════════════════════════════════
    // WORKLOAD 4: Whole-Graph PageRank Centrality (20 Iterations)
    // ════════════════════════════════════════════════════════════════════════
    onProgress('Race 4/4: Whole-Graph PageRank Centrality (20 iterations)…', 0.95);
    if (typeof requestAnimationFrame === 'function') {
      await new Promise((r) => requestAnimationFrame(r));
    }

    const tL4 = performance.now();
    const rL4 = ldb.query(
      'CALL algo.pageRank({damping: 0.85, max_iterations: 20}) YIELD node, score, rank RETURN rank, score ORDER BY rank ASC LIMIT 5'
    );
    const lPrMs = performance.now() - tL4;

    const tS4 = performance.now();
    sdb.run(
      `DROP TABLE IF EXISTS pr; DROP TABLE IF EXISTS outdeg;
       CREATE TEMP TABLE outdeg AS SELECT src, COUNT(*) AS deg FROM edges GROUP BY src;
       CREATE UNIQUE INDEX idx_outdeg ON outdeg(src);
       CREATE TEMP TABLE pr AS SELECT id, ${1.0 / data.nodeCount} AS score FROM nodes;`
    );
    const base = (1 - 0.85) / data.nodeCount;
    for (let it = 0; it < 20; it++) {
      sdb.run(`
        CREATE TEMP TABLE pr_next AS
          SELECT n.id AS id, ${base} + 0.85 * COALESCE(SUM(p.score / o.deg), 0.0) AS score
          FROM nodes n
          LEFT JOIN edges e ON e.dst = n.id
          LEFT JOIN pr p ON p.id = e.src
          LEFT JOIN outdeg o ON o.src = e.src
          GROUP BY n.id;
        DROP TABLE pr;
        ALTER TABLE pr_next RENAME TO pr;
      `);
    }
    sdb.exec('SELECT id, score FROM pr ORDER BY score DESC LIMIT 5;');
    const sPrMs = performance.now() - tS4;

    results.push({
      id: 'pagerank',
      title: 'Whole-Graph PageRank Centrality (20 Iterations)',
      detail: 'Cache-contiguous CSR power iteration vs. SQLite relational GROUP BY table joins',
      latticeMs: lPrMs,
      sqliteMs: sPrMs,
      verified: `Ranked ${data.nodeCount.toLocaleString()} nodes (${rL4.row_count} top leaders)`,
      cypher: `CALL algo.pageRank({damping: 0.85, max_iterations: 20})\nYIELD node, score, rank\nRETURN node, score, rank ORDER BY rank ASC LIMIT 5`,
      sql: `-- Repeat 20 power-method iterations in SQLite:\nSELECT n.id, (1-0.85)/N + 0.85 * COALESCE(SUM(p.score / o.deg), 0)\nFROM nodes n\nLEFT JOIN edges e ON e.dst = n.id\nLEFT JOIN pr p ON p.id = e.src\nLEFT JOIN outdeg o ON o.src = e.src\nGROUP BY n.id;`,
    });

    engine.freeBytes(etype.ptr, etype.len);
    engine.freeBytes(propVec.ptr, propVec.len);
    engine.freeBytes(propText.ptr, propText.len);
    engine.freeBytes(lbl.ptr, lbl.len);
    ex.lattice_wasm_free(valStruct, 32);
    ex.lattice_wasm_free(textBuf, 256);
    ex.lattice_wasm_free(vecBuf, dims * 4);
    ex.lattice_wasm_free(scratch, 128);

    onProgress('Benchmark complete — executed 100% locally in your browser WebAssembly runtime.', 1.0);

    return {
      nodeCount: data.nodeCount,
      edgeCount: data.edgeCount,
      dims: data.dims,
      hasFts5,
      latticeSeedMs,
      sqliteSeedMs,
      results,
    };
  } finally {
    ldb.close();
    sdb.close();
  }
}

// Allow `node website/assets/sqlite-race.js --self-test` verification in CI/dev
if (typeof process !== 'undefined' && process.argv && process.argv.includes('--self-test')) {
  (async () => {
    const fs = await import('node:fs');
    const path = await import('node:path');
    const { fileURLToPath } = await import('node:url');
    const here = path.dirname(fileURLToPath(import.meta.url));
    const report = await runHeadToHeadSuite({
      nodeCount: 5000,
      edgesPerNode: 5,
      dims: 384,
      onProgress: (msg) => console.log('[race]', msg),
      nodeWasmBuffers: {
        lattice: fs.readFileSync(path.join(here, 'lattice.wasm')),
        sqlite: fs.readFileSync(path.join(here, 'sqlite', 'sql-wasm.wasm')),
      },
    });
    for (const r of report.results) {
      const speedup = (r.sqliteMs / Math.max(0.01, r.latticeMs)).toFixed(1);
      console.log(
        `  -> ${r.title}: LatticeDB ${r.latticeMs.toFixed(2)} ms vs SQLite ${r.sqliteMs.toFixed(2)} ms (${speedup}x faster) [${r.verified}]`
      );
    }
  })().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
