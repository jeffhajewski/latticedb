import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';

import {
  Database,
  SnapshotSession,
  createAgentMemoryToolkit,
  deserialize,
  isLibraryAvailable,
  syncSnapshot,
} from '../src';
import { LocalEmbedder } from '../src/embedding';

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
});
