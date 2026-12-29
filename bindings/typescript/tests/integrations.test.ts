import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';

import {
  Database,
  LatticeChatMemory,
  LatticeChatMessageHistory,
  LatticeGraphRAGRetriever,
  LatticeRetriever,
  LatticeSandboxManager,
  LatticeToolSpec,
  LatticeVectorStore,
  SimpleLangChainMessage,
  SnapshotSession,
  createAgentMemoryToolkit,
  createLatticeTools,
  createVercelAiTools,
  deserialize,
  isLibraryAvailable,
  syncSnapshot,
  toAnthropicTools,
  toOpenAiTools,
} from '../src';
import {
  LocalEmbedder,
  nativeEmbed,
  nativeEmbedBatch,
  nativeEmbedInfo,
  nativeRerank,
} from '../src/embedding';

const describeIfLib = isLibraryAvailable() ? describe : describe.skip;

describeIfLib('LocalEmbedder, AgentMemoryToolkit, and SnapshotSession', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-integrations-test-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('batches vectors through LocalEmbedder and AutoEmbedder', async () => {
    const batchSizes: number[] = [];
    const embedder = new LocalEmbedder({
      dimensions: 4,
      normalize: true,
      batchFn: async (texts) => {
        batchSizes.push(texts.length);
        return texts.map((t) => {
          const lower = t.toLowerCase();
          return [
            lower.includes('graph') ? 1 : 0,
            lower.includes('vector') ? 1 : 0,
            lower.includes('agent') ? 1 : 0,
            t.length / 100,
          ];
        });
      },
    });

    const single = await embedder.embed('graph agent');
    expect(single.length).toBe(4);
    const norm = Math.hypot(...Array.from(single));
    expect(Math.abs(norm - 1.0)).toBeLessThan(1e-5);
    expect(batchSizes).toEqual([1]);

    const dbPath = path.join(tmpDir, 'local_embed.ltdb');
    const db = new Database(dbPath, { create: true });
    await db.open();
    try {
      await db.write(async (txn) => {
        await txn.batchInsertNodes([
          { labels: ['Note'], properties: { text: 'Graph storage engine' } },
          { labels: ['Note'], properties: { text: 'Vector quantization SQ8' } },
          { labels: ['Note'], properties: { text: 'Agent memory recall' } },
        ]);
      });

      const pipeline = await db.autoEmbed({
        label: 'Note',
        sourceProperty: 'text',
        embedder,
      });
      const count = await pipeline.backfill();
      expect(count).toBe(3);
      expect(batchSizes[batchSizes.length - 1]).toBe(3);

      const hits = await db.vectorSearch(await embedder.embed('vector'), {
        label: 'Note',
        property: 'embedding',
        k: 1,
      });
      expect(hits.length).toBe(1);
    } finally {
      await db.close();
    }
  });

  it('deduplicates entities, executes LLM tool calls, and merges CoW branches via AgentMemoryToolkit', async () => {
    const dbPath = path.join(tmpDir, 'toolkit.ltdb');
    const db = new Database(dbPath, { create: true });
    await db.open();
    try {
      const embedder = new LocalEmbedder({ backend: 'hash', dimensions: 32 });
      const toolkit = await createAgentMemoryToolkit(db, { embedder });
      expect(toolkit.tools.length).toBe(5);

      const rem = await toolkit.executeTool(
        'lattice_remember',
        JSON.stringify({
          text: 'LatticeDB combines BM25, HNSW vectors, and Personalized PageRank',
          entities: ['LatticeDB', 'PageRank'],
          importance: 2.0,
        })
      );
      expect(typeof rem.memoryId).toBe('number');

      // Typo resolves to canonical LatticeDB node instead of creating a duplicate
      await toolkit.executeTool('lattice_link_entities', {
        source: 'LaticeDB',
        relation: 'IMPLEMENTS',
        target: 'PageRank',
      });

      const entityCount = await db.query('MATCH (e:Entity) RETURN count(e) AS c');
      expect(entityCount.rows[0]?.c).toBe(BigInt(2));

      // Speculative CoW branch merged back
      const branch = await toolkit.fork();
      try {
        await branch.remember({
          text: 'Copy-on-Write forks share unmodified 4 KB pages',
          entities: ['LatticeDB'],
        });
        const diff = await branch.diff(toolkit);
        expect(diff.is_empty).toBe(false);
        await toolkit.merge(branch);
      } finally {
        await branch.db.close();
      }

      const recalled = await toolkit.executeTool('lattice_recall', {
        query: 'Personalized PageRank and Copy-on-Write forks',
        maxTokens: 1000,
      });
      expect(Number(recalled.nodeCount)).toBeGreaterThanOrEqual(2);
      expect(String(recalled.text)).toContain('LatticeDB');
    } finally {
      await db.close();
    }
  });

  it('rebases concurrent object-store updates cleanly via syncSnapshot 3-way CoW merge', async () => {
    let remoteBlob: Uint8Array | null = null;
    let remoteEtag = 'v0';

    const seed = new Database(':memory:');
    await seed.open();
    try {
      await seed.write(async (txn) => {
        await txn.batchInsertNodes([{ labels: ['Entity'], properties: { name: 'SharedRoot' } }]);
      });
      remoteBlob = seed.serialize();
      remoteEtag = 'v1';
    } finally {
      await seed.close();
    }

    let injectedConflict = false;
    const { rebases } = await syncSnapshot({
      pull: async () => ({ bytes: remoteBlob, version: remoteEtag }),
      push: async (newBytes, expectedVersion) => {
        if (!injectedConflict) {
          injectedConflict = true;
          const peer = await SnapshotSession.fromBytes(remoteBlob);
          try {
            await peer.db.write(async (txn) => {
              await txn.batchInsertNodes([
                { labels: ['Memory'], properties: { text: 'Written by Worker B' } },
              ]);
            });
            remoteBlob = peer.exportBytes();
            remoteEtag = 'v2';
          } finally {
            await peer.close();
          }
        }
        if (expectedVersion !== remoteEtag) {
          return false;
        }
        remoteBlob = newBytes;
        remoteEtag = `v${Number(remoteEtag.slice(1)) + 1}`;
        return true;
      },
      mutate: async (db) => {
        await db.write(async (txn) => {
          await txn.batchInsertNodes([
            { labels: ['Memory'], properties: { text: 'Written by Worker A' } },
          ]);
        });
      },
    });

    expect(rebases).toBe(1);
    expect(remoteEtag).toBe('v3');
    expect(remoteBlob).not.toBeNull();

    const finalDb = deserialize(remoteBlob!, {}, false);
    try {
      const mems = await finalDb.query('MATCH (m:Memory) RETURN m.text AS t');
      const texts = mems.rows.map((r) => String(r.t)).sort();
      expect(texts).toEqual(['Written by Worker A', 'Written by Worker B']);

      const roots = await finalDb.query("MATCH (e:Entity {name: 'SharedRoot'}) RETURN count(e) AS c");
      expect(roots.rows[0]?.c).toBe(BigInt(1));
    } finally {
      await finalDb.close();
    }
  });

  it('runs native GGUF embeddings via nativeEmbed, default LocalEmbedder, and Cypher embed()', async () => {
    const ggufPath = path.join(tmpDir, 'synthetic_bert.gguf');
    writeSyntheticBertGguf(ggufPath);

    const info = nativeEmbedInfo(ggufPath, { pull: false });
    expect(info.dimensions).toBe(8);
    expect(['apple_metal_amx', 'apple_accelerate_amx', 'simd_cpu']).toContain(info.backend);
    expect(info.path).toBe(ggufPath);

    const vHello = nativeEmbed('hello world', ggufPath);
    expect(vHello.length).toBe(8);
    const norm = Math.hypot(...Array.from(vHello));
    expect(Math.abs(norm - 1.0)).toBeLessThan(1e-4);

    const batch = nativeEmbedBatch(['hello world', 'graph vector'], ggufPath);
    expect(batch.length).toBe(2);
    for (let i = 0; i < 8; i++) {
      expect(Math.abs((batch[0]?.[i] ?? 0) - (vHello[i] ?? 0))).toBeLessThan(1e-5);
    }

    const prevEnv = process.env.LATTICE_EMBED_MODEL;
    process.env.LATTICE_EMBED_MODEL = ggufPath;
    try {
      const defaultEmbedder = new LocalEmbedder();
      expect(defaultEmbedder.dimensions).toBe(8);
      const vDefault = await defaultEmbedder.embed('hello world');
      for (let i = 0; i < 8; i++) {
        expect(Math.abs((vDefault[i] ?? 0) - (vHello[i] ?? 0))).toBeLessThan(1e-5);
      }

      const db = new Database(':memory:', { enableVectors: true, vectorDimensions: 8 });
      await db.open();
      try {
        await db.query(
          "CREATE (d:Doc {title: 'hello'}) SET d.embedding = embed('hello world', $model)",
          { model: ggufPath }
        );
        await db.query(
          "CREATE (d:Doc {title: 'graph'}) SET d.embedding = embed('graph vector', $model)",
          { model: ggufPath }
        );
        const res = await db.query(
          "MATCH (d:Doc) WHERE d.embedding <=> embed('hello world', $model) < 0.5 " +
            "RETURN d.title AS t, d.embedding <=> embed('hello world', $model) AS dist " +
            'ORDER BY dist LIMIT 1',
          { model: ggufPath }
        );
        expect(res.rows.length).toBe(1);
        expect(res.rows[0]?.t).toBe('hello');
        expect(Number(res.rows[0]?.dist)).toBeLessThan(1e-4);
      } finally {
        await db.close();
      }
    } finally {
      if (prevEnv === undefined) {
        delete process.env.LATTICE_EMBED_MODEL;
      } else {
        process.env.LATTICE_EMBED_MODEL = prevEnv;
      }
    }
  });

  it('supports nativeRerank, retrieveContext v3 local reranking, and Temporal Cypher MATCH ... AS OF', async () => {
    const ggufPath = path.join(tmpDir, 'synthetic_rerank.gguf');
    writeSyntheticBertGguf(ggufPath);

    expect(nativeRerank('hello world', [])).toEqual([]);
    const scores = nativeRerank('hello world', ['hello world', 'graph vector'], ggufPath);
    expect(scores.length).toBe(2);
    expect(scores[0]!).toBeGreaterThan(scores[1]!);

    const db = new Database(':memory:', { create: true });
    await db.open();
    try {
      await db.createNodeFtsIndex('Fact', 'text');
      await db.query(
        "CREATE (a:Person {name: 'Alice', valid_from: 1000}), " +
          "(c1:Company {name: 'OldCorp', valid_from: 500}), " +
          "(c2:Company {name: 'NewCorp', valid_from: 1500}), " +
          '(a)-[:WORKS_AT {valid_from: 1000, valid_to: 2000}]->(c1), ' +
          '(a)-[:WORKS_AT {valid_from: 2000}]->(c2), ' +
          "(f1:Fact {text: 'hello world', valid_from: 1000}), " +
          "(f2:Fact {text: 'graph vector', valid_from: 1000})"
      );

      const cypherRanked = await db.query(
        "MATCH (f:Fact) RETURN f.text AS t, rerank('hello world', f.text, $m) AS s ORDER BY s DESC",
        { m: ggufPath }
      );
      expect(cypherRanked.rows.length).toBe(2);
      expect(cypherRanked.rows[0]?.t).toBe('hello world');

      const fRows = await db.query('MATCH (f:Fact) RETURN id(f) AS id ORDER BY id');
      const seedIds = fRows.rows.map((r) => BigInt(r.id as bigint));

      const ctx = await db.retrieveContext({
        query: 'hello world',
        seeds: seedIds,
        useLocalRerank: true,
        rerankModel: ggufPath,
        rerankProperty: 'text',
      });
      expect(ctx.nodes.length).toBe(2);
      expect(ctx.nodes[0]?.properties.text).toBe('hello world');

      const past = await db.query(
        "MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF $ts RETURN c.name AS c",
        { ts: 1500 }
      );
      expect(past.rows.map((r) => r.c)).toEqual(['OldCorp']);

      const current = await db.query(
        "MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF $ts RETURN c.name AS c",
        { ts: 2000 }
      );
      expect(current.rows.map((r) => r.c)).toEqual(['NewCorp']);
    } finally {
      await db.close();
    }
  });

  it('incrementally indexes a Markdown + TypeScript directory into a knowledge graph', async () => {
    const repoDir = path.join(tmpDir, 'sample_repo');
    fs.mkdirSync(path.join(repoDir, 'docs'), { recursive: true });
    fs.mkdirSync(path.join(repoDir, 'src'), { recursive: true });

    fs.writeFileSync(
      path.join(repoDir, 'docs', 'overview.md'),
      '# System Overview\nConnects `GraphPlanner` with [[design]].\n'
    );
    fs.writeFileSync(
      path.join(repoDir, 'docs', 'design.md'),
      '# Design Notes\nPersonalized PageRank over code and docs.\n'
    );
    fs.writeFileSync(
      path.join(repoDir, 'src', 'planner.ts'),
      "import { formatPlan } from './explain.js';\n\nexport class GraphPlanner {\n  run(): string { return formatPlan(); }\n}\n"
    );
    fs.writeFileSync(
      path.join(repoDir, 'src', 'explain.ts'),
      "export function formatPlan(): string {\n  return 'ok';\n}\n"
    );

    const db = new Database(path.join(tmpDir, 'repo_index.ltdb'), { create: true });
    await db.open();
    try {
      const st1 = await db.indexDirectory(repoDir, {
        useHashEmbed: true,
        hashEmbedDims: 64,
      });
      expect(st1.filesAdded).toBe(4);
      expect(st1.filesUnchanged).toBe(0);
      expect(st1.symbolsCreated).toBe(2);
      expect(st1.embeddingsComputed).toBe(st1.sectionsCreated);

      // TypeScript ESM `.js` import resolves to `.ts` target file!
      const imp = await db.query(
        "MATCH (:Document {path: 'src/planner.ts'})-[:IMPORTS]->(d:Document) RETURN d.path AS p"
      );
      expect(imp.rows.map((r) => r.p)).toEqual(['src/explain.ts']);

      // Second pass skips unchanged files
      const st2 = await db.indexDirectory(repoDir, {
        useHashEmbed: true,
        hashEmbedDims: 64,
      });
      expect(st2.filesUnchanged).toBe(4);
      expect(st2.filesAdded).toBe(0);

      // Modify design.md and delete explain.ts
      fs.writeFileSync(
        path.join(repoDir, 'docs', 'design.md'),
        '# Design Notes v2\nCross-encoder reranking added.\n'
      );
      fs.unlinkSync(path.join(repoDir, 'src', 'explain.ts'));

      const st3 = await db.indexDirectory(repoDir, {
        useHashEmbed: true,
        hashEmbedDims: 64,
      });
      expect(st3.filesUpdated).toBe(1);
      expect(st3.filesDeleted).toBe(1);
      expect(st3.filesUnchanged).toBe(2);
    } finally {
      await db.close();
    }
  });

  it('supports createVercelAiTools, LatticeRetriever, and LatticeChatMemory', async () => {
    const db = new Database(path.join(tmpDir, 'adapters.ltdb'), { create: true });
    await db.open();
    try {
      const tools = await createVercelAiTools(db);
      expect(Object.keys(tools)).toEqual(
        expect.arrayContaining([
          'lattice_remember',
          'lattice_recall',
          'lattice_link_entities',
          'lattice_resolve_entity',
          'lattice_query',
          'lattice_index_directory',
        ])
      );
      await tools.lattice_remember!.execute({
        text: 'ARIES write-ahead log ensures crash recovery durability.',
        entities: ['ARIES', 'WAL'],
        importance: 1.5,
      });
      const recalledTool = await tools.lattice_recall!.execute({ query: 'ARIES' });
      expect(Number(recalledTool.nodeCount)).toBeGreaterThanOrEqual(1);

      const retriever = new LatticeRetriever(db, {
        ftsLabel: 'Memory',
        ftsProperty: 'text',
        maxNodes: 5,
      });
      const docs = await retriever.invoke('ARIES');
      expect(docs.length).toBeGreaterThanOrEqual(1);
      expect(docs[0]?.pageContent).toContain('ARIES');
      expect(docs[0]?.metadata.labels).toEqual(['Memory']);

      const chat = new LatticeChatMemory(db, { sessionId: 'ts-session-1' });
      await chat.addMessage({
        role: 'user',
        content: 'Switching from Postgre-SQL to LatticeDB.',
        entities: ['Postgre-SQL', 'LatticeDB'],
        timestampMs: 1000,
      });
      await chat.addMessage({
        role: 'assistant',
        content: 'PostgreSQL migration recorded.',
        entities: ['PostgreSQL'],
        timestampMs: 2000,
      });

      const msgs = await chat.getMessages();
      expect(msgs.map((m) => [m.role, m.turnIndex])).toEqual([
        ['user', 0],
        ['assistant', 1],
      ]);

      const pastMsgs = await chat.getMessages({ asOfMs: 1500 });
      expect(pastMsgs.length).toBe(1);
      expect(pastMsgs[0]?.role).toBe('user');

      const chatCtx = await chat.recall('migration');
      expect(chatCtx.nodes.length).toBeGreaterThanOrEqual(1);

      const deleted = await chat.clear();
      expect(deleted).toBe(2);
      expect(await chat.getMessages()).toEqual([]);
    } finally {
      await db.close();
    }
  });

  it('supports createLatticeTools with toolWrapper, temporal assertions, CoW sandboxes, and provenance forget', async () => {
    const db = new Database(path.join(tmpDir, 'vercel_tools.ltdb'), { create: true });
    await db.open();
    try {
      const wrappedNames: string[] = [];
      const mockVercelTool = (spec: LatticeToolSpec, name: string) => {
        wrappedNames.push(name);
        return { ...spec, wrappedByVercelAi: true as const };
      };

      const sandbox = new LatticeSandboxManager(db);
      const tools = createLatticeTools(db, {
        useHashEmbed: true,
        vectorDimensions: 32,
        sandbox,
        toolWrapper: mockVercelTool,
      });

      expect(wrappedNames).toEqual([
        'rememberFact',
        'assertTemporalFact',
        'recallContext',
        'forgetProvenance',
        'queryCypher',
        'forkSandbox',
        'diffSandbox',
        'mergeSandbox',
      ]);
      expect(tools.rememberFact.wrappedByVercelAi).toBe(true);
      expect(toOpenAiTools(tools).length).toBe(8);
      expect(toAnthropicTools(tools).length).toBe(8);

      const memRes = await tools.rememberFact.execute({
        text: 'ServiceMesh routes traffic across edge clusters.',
        entities: ['ServiceMesh', 'EdgeCluster'],
      });
      expect(memRes.entitiesLinked).toBe(2);

      // Temporal assertion + functional supersession
      const t1 = await tools.assertTemporalFact.execute({
        source: 'ServiceMesh',
        relation: 'DEPLOYED_ON',
        target: 'ClusterV1',
        validFromMs: 1000,
      });
      expect(t1.supersededCount).toBe(0);

      const t2 = await tools.assertTemporalFact.execute({
        source: 'ServiceMesh',
        relation: 'DEPLOYED_ON',
        target: 'ClusterV2',
        validFromMs: 2000,
      });
      expect(t2.supersededCount).toBe(1);

      const pastAsOf = await tools.queryCypher.execute({
        cypher:
          "MATCH (:Entity {name: 'ServiceMesh'})-[:DEPLOYED_ON]->(c:Entity) AS OF $ts RETURN c.name AS name",
        parameters: { ts: 1500 },
      });
      expect((pastAsOf.rows as Array<{ name: string }>).map((r) => r.name)).toEqual([
        'ClusterV1',
      ]);

      const recalledCtx = await tools.recallContext.execute({
        query: 'ServiceMesh',
        activeOnly: true,
      });
      expect(Number(recalledCtx.nodeCount)).toBeGreaterThanOrEqual(1);

      // Speculative CoW sandbox workflow: fork -> mutate -> diff -> merge
      const forked = await tools.forkSandbox.execute({ name: 'canary' });
      expect(forked.sandbox).toBe('canary');

      await tools.rememberFact.execute({
        text: 'Canary rollout validated zero-copy snapshots.',
        entities: ['CanaryFlag'],
        sandbox: 'canary',
      });

      const mainBefore = await tools.queryCypher.execute({
        cypher: "MATCH (e:Entity {name: 'CanaryFlag'}) RETURN count(e) AS c",
      });
      expect((mainBefore.rows as Array<{ c: number }>)[0]?.c).toBe(0);

      const diffRes = await tools.diffSandbox.execute({ sandbox: 'canary' });
      expect(diffRes.isEmpty).toBe(false);

      await tools.mergeSandbox.execute({ sandbox: 'canary' });
      const mainAfter = await tools.queryCypher.execute({
        cypher: "MATCH (e:Entity {name: 'CanaryFlag'}) RETURN count(e) AS c",
      });
      expect((mainAfter.rows as Array<{ c: number }>)[0]?.c).toBe(1);

      // Transitive provenance cascade invalidation via forgetProvenance
      let rawDocId = BigInt(0);
      await db.write(async (txn) => {
        const src = await txn.createNode({
          labels: ['RawSource'],
          properties: { id: 'doc-99', secret: 'pii' },
        });
        const derived = await txn.createNode({
          labels: ['DerivedSummary'],
          properties: { text: 'summary of pii' },
        });
        await txn.createEdge(derived.id, src.id, 'DERIVED_FROM');
        rawDocId = src.id;
      });

      const forgetRes = await tools.forgetProvenance.execute({
        rootNodeIds: [Number(rawDocId)],
        mode: 'tombstone',
        preserveProperty: 'id',
      });
      expect(forgetRes.rootsProcessed).toBe(1);
      expect(forgetRes.derivedAffected).toBe(1);
    } finally {
      await db.close();
    }
  });

  it('supports @langchain/core-compatible LatticeVectorStore, LatticeGraphRAGRetriever, and LatticeChatMessageHistory', async () => {
    const db = new Database(path.join(tmpDir, 'langchain_ts.ltdb'), { create: true });
    await db.open();
    try {
      const fakeEmbeddings = {
        embedQuery: async (text: string): Promise<number[]> => {
          const lower = text.toLowerCase();
          const v = [
            lower.includes('graph') ? 1 : 0,
            lower.includes('vector') ? 1 : 0,
            lower.includes('temporal') ? 1 : 0,
            0.1,
          ];
          const norm = Math.hypot(...v);
          return v.map((x) => x / norm);
        },
        embedDocuments: async (texts: string[]): Promise<number[][]> => {
          const out: number[][] = [];
          for (const t of texts) {
            out.push(await fakeEmbeddings.embedQuery(t));
          }
          return out;
        },
      };

      const store = new LatticeVectorStore(fakeEmbeddings, {
        db,
        label: 'Chunk',
        metadataProperties: ['tenant', 'tier'],
      });
      expect(store._vectorstoreType()).toBe('latticedb');

      const ids = await store.addTexts(
        [
          'Graph Personalized PageRank traversal',
          'Graph traversal for tenant beta',
          'Vector HNSW SQ8 quantization',
          'Temporal AS OF Cypher queries',
        ],
        [
          { tenant: 'acme', tier: 'pro' },
          { tenant: 'beta', tier: 'pro' },
          { tenant: 'acme', tier: 'free' },
          { tenant: 'acme', tier: 'pro' },
        ],
        { ids: ['k1', 'k2', 'k3', 'k4'] }
      );
      expect(ids).toEqual(['k1', 'k2', 'k3', 'k4']);

      // Upsert existing ID updates pageContent cleanly
      await store.addDocuments([
        {
          id: 'k1',
          pageContent: 'Graph Personalized PageRank traversal v2',
          metadata: { tenant: 'acme', tier: 'pro' },
        },
      ]);

      // Single-key filter pushes down to db.vectorSearchFiltered
      const scored = await store.similaritySearchWithScore('graph traversal', 3, {
        tenant: 'acme',
      });
      expect(scored.length).toBeGreaterThanOrEqual(1);
      expect(scored.every(([doc]) => doc.metadata.tenant === 'acme')).toBe(true);
      expect(scored[0]?.[0].id).toBe('k1');
      expect(scored[0]?.[0].pageContent).toContain('v2');
      expect(scored[0]?.[1]).toBeGreaterThan(0.8);

      // Multi-key filter + asRetriever
      const multi = await store.similaritySearch('temporal', 4, {
        tenant: 'acme',
        tier: 'pro',
      });
      expect(multi.every((d) => d.metadata.tenant === 'acme' && d.metadata.tier === 'pro')).toBe(
        true
      );

      const lcVecRetriever = store.asRetriever({ k: 2, filter: { tenant: 'acme' } });
      const retrievedVecDocs = await lcVecRetriever.getRelevantDocuments('vector quantization');
      expect(retrievedVecDocs.some((d) => d.id === 'k3')).toBe(true);

      await store.delete({ ids: ['k1'] });
      const afterDelete = await store.similaritySearch('graph', 4, { tenant: 'acme' });
      expect(afterDelete.every((d) => d.id !== 'k1')).toBe(true);

      // LatticeGraphRAGRetriever with temporal AS OF & rendered subgraph context
      await db.createNodePropertyIndex('PersonNode', 'name');
      await db.createNodeFtsIndex('PersonNode', 'name');
      await db.write(async (txn) => {
        const alice = await txn.upsertNodeByKey('PersonNode', 'name', 'Alice', {
          text: 'Alice database architect',
        });
        const oldTeam = await txn.upsertNodeByKey('PersonNode', 'name', 'StorageV1', {
          text: 'Legacy storage team',
          valid_from: 1000,
          valid_to: 2000,
        });
        const newTeam = await txn.upsertNodeByKey('PersonNode', 'name', 'StorageV2', {
          text: 'ARIES WAL storage team',
          valid_from: 2000,
        });
        await txn.assertTemporalEdge({
          sourceId: alice.nodeId,
          targetId: oldTeam.nodeId,
          type: 'LEADS',
          validFromMs: 1000,
        });
        await txn.assertTemporalEdge({
          sourceId: alice.nodeId,
          targetId: newTeam.nodeId,
          type: 'LEADS',
          validFromMs: 2000,
        });
      });

      const activeGraphRet = new LatticeGraphRAGRetriever(db, {
        ftsLabel: 'PersonNode',
        ftsProperty: 'name',
        activeOnly: true,
        includeRenderedContext: true,
      });
      const graphDocs = await activeGraphRet._getRelevantDocuments('Alice');
      expect(graphDocs[0]?.metadata.kind).toBe('subgraph_context');
      const activeNames = graphDocs.slice(1).map((d) => d.metadata.name);
      expect(activeNames).toContain('StorageV2');
      expect(activeNames).not.toContain('StorageV1');

      const pastGraphRet = new LatticeGraphRAGRetriever(db, {
        ftsLabel: 'PersonNode',
        ftsProperty: 'name',
        asOfMs: 1500,
      });
      const pastGraphDocs = await pastGraphRet.getRelevantDocuments('Alice');
      expect(pastGraphDocs.map((d) => d.metadata.name)).toContain('StorageV1');

      // LatticeChatMessageHistory (@langchain/core BaseChatMessageHistory methods)
      const chatHistory = new LatticeChatMessageHistory(db, { sessionId: 'lc-ts-chat' });
      await chatHistory.addUserMessage('Hello from LangChain.js', {
        entities: ['LangChain'],
        timestampMs: 1000,
      });
      await chatHistory.addAIMessage('LatticeDB persistent history active.', {
        entities: ['LatticeDB'],
        timestampMs: 2000,
      });
      await chatHistory.addMessage(
        new SimpleLangChainMessage('human', 'Follow-up turn', { timestampMs: 3000 })
      );

      const lcMsgs = await chatHistory.getMessages();
      expect(lcMsgs.map((m) => m._getType())).toEqual(['human', 'ai', 'human']);
      const asOfMsgs = await chatHistory.getMessagesAsOf(1500);
      expect(asOfMsgs.length).toBe(1);
      expect(asOfMsgs[0]?.content).toBe('Hello from LangChain.js');

      const chatRecall = await chatHistory.recall('LangChain');
      expect(chatRecall.nodes.length).toBeGreaterThanOrEqual(1);

      await chatHistory.clear();
      expect(await chatHistory.getMessages()).toEqual([]);
    } finally {
      await db.close();
    }
  });
});

function writeSyntheticBertGguf(destPath: string): void {
  const vocab = [
    '[PAD]',
    '[UNK]',
    '[CLS]',
    '[SEP]',
    '\u2581hello',
    '\u2581world',
    '\u2581graph',
    '\u2581vector',
  ];
  const specs: Array<[string, number[]]> = [
    ['token_embd.weight', [8, vocab.length]],
    ['position_embd.weight', [8, 16]],
    ['token_types.weight', [8, 2]],
    ['token_embd_norm.weight', [8]],
    ['token_embd_norm.bias', [8]],
    ['blk.0.attn_q.weight', [8, 8]],
    ['blk.0.attn_q.bias', [8]],
    ['blk.0.attn_k.weight', [8, 8]],
    ['blk.0.attn_k.bias', [8]],
    ['blk.0.attn_v.weight', [8, 8]],
    ['blk.0.attn_v.bias', [8]],
    ['blk.0.attn_output.weight', [8, 8]],
    ['blk.0.attn_output.bias', [8]],
    ['blk.0.attn_output_norm.weight', [8]],
    ['blk.0.attn_output_norm.bias', [8]],
    ['blk.0.ffn_up.weight', [8, 16]],
    ['blk.0.ffn_up.bias', [16]],
    ['blk.0.ffn_down.weight', [16, 8]],
    ['blk.0.ffn_down.bias', [8]],
    ['blk.0.layer_output_norm.weight', [8]],
    ['blk.0.layer_output_norm.bias', [8]],
  ];

  const hdrChunks: Buffer[] = [];
  const pushU32 = (v: number): void => {
    const b = Buffer.alloc(4);
    b.writeUInt32LE(v, 0);
    hdrChunks.push(b);
  };
  const pushU64 = (v: number): void => {
    const b = Buffer.alloc(8);
    b.writeBigUInt64LE(BigInt(v), 0);
    hdrChunks.push(b);
  };
  const pushF32 = (v: number): void => {
    const b = Buffer.alloc(4);
    b.writeFloatLE(v, 0);
    hdrChunks.push(b);
  };
  const pushStr = (s: string): void => {
    const raw = Buffer.from(s, 'utf8');
    pushU64(raw.length);
    hdrChunks.push(raw);
  };
  const kvStr = (k: string, v: string): void => {
    pushStr(k);
    pushU32(8);
    pushStr(v);
  };
  const kvU32 = (k: string, v: number): void => {
    pushStr(k);
    pushU32(4);
    pushU32(v);
  };
  const kvF32 = (k: string, v: number): void => {
    pushStr(k);
    pushU32(6);
    pushF32(v);
  };

  hdrChunks.push(Buffer.from('GGUF', 'ascii'));
  pushU32(3);
  pushU64(specs.length);
  pushU64(14);

  kvStr('general.architecture', 'bert');
  kvStr('general.name', 'ts-synthetic-bert');
  kvU32('bert.block_count', 1);
  kvU32('bert.context_length', 16);
  kvU32('bert.embedding_length', 8);
  kvU32('bert.feed_forward_length', 16);
  kvU32('bert.attention.head_count', 2);
  kvF32('bert.attention.layer_norm_epsilon', 1e-12);
  kvU32('bert.pooling_type', 1);
  kvU32('tokenizer.ggml.cls_token_id', 2);
  kvU32('tokenizer.ggml.seperator_token_id', 3);
  kvU32('tokenizer.ggml.unknown_token_id', 1);
  kvU32('tokenizer.ggml.padding_token_id', 0);

  pushStr('tokenizer.ggml.tokens');
  pushU32(9);
  pushU32(8);
  pushU64(vocab.length);
  for (const tok of vocab) {
    pushStr(tok);
  }

  const dataChunks: Buffer[] = [];
  let dataLen = 0;

  specs.forEach(([name, dims], sIdx) => {
    const pad = (32 - (dataLen % 32)) % 32;
    if (pad > 0) {
      dataChunks.push(Buffer.alloc(pad));
      dataLen += pad;
    }
    const relOff = dataLen;
    pushStr(name);
    pushU32(dims.length);
    let count = 1;
    for (const d of dims) {
      pushU64(d);
      count *= d;
    }
    pushU32(0); // F32
    pushU64(relOff);

    const isNormW = name.endsWith('norm.weight');
    const isBias = name.endsWith('.bias');
    const tbuf = Buffer.alloc(count * 4);
    for (let k = 0; k < count; k++) {
      const val = isNormW ? 1.0 : isBias ? 0.0 : 0.05 * Math.sin(sIdx * 37 + k);
      tbuf.writeFloatLE(val, k * 4);
    }
    dataChunks.push(tbuf);
    dataLen += tbuf.length;
  });

  const hdr = Buffer.concat(hdrChunks);
  const hdrPad = (32 - (hdr.length % 32)) % 32;
  const full = Buffer.concat([hdr, Buffer.alloc(hdrPad), ...dataChunks]);
  fs.writeFileSync(destPath, full);
}
