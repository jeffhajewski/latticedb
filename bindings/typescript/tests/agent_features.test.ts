import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Database, isLibraryAvailable } from '../src';

const describeIfLib = isLibraryAvailable() ? describe : describe.skip;

describeIfLib('Agent features: resolveEntity, batchInsertEdges, recency & importance', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-ts-agent-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('resolves duplicate/typo entity surface forms and batch-inserts relationships', async () => {
    const db = new Database(path.join(tmpDir, 'entities.ltdb'), { create: true });
    await db.open();
    try {
      await db.createNodePropertyIndex('Entity', 'name');
      await db.createNodeFtsIndex('Entity', 'name');

      await db.write(async (txn) => {
        const pg = await txn.resolveEntity({ label: 'Entity', name: 'PostgreSQL' });
        expect(pg.created).toBe(true);
        expect(pg.matchKind).toBe('created');

        const folded = await txn.resolveEntity({ label: 'Entity', name: 'Postgre-SQL' });
        expect(folded.created).toBe(false);
        expect(folded.nodeId).toBe(pg.nodeId);
        expect(folded.matchKind).toBe('exact');

        const fuzzy = await txn.resolveEntity({ label: 'Entity', name: 'PostgrSQL' });
        expect(fuzzy.created).toBe(false);
        expect(fuzzy.nodeId).toBe(pg.nodeId);
        expect(fuzzy.matchKind).toBe('fuzzy');

        const aliasHit = await txn.resolveEntity({ label: 'Entity', name: 'PostgrSQL' });
        expect(aliasHit.nodeId).toBe(pg.nodeId);
        expect(aliasHit.matchKind).toBe('alias');

        const lt = await txn.resolveEntity({ label: 'Entity', name: 'LatticeDB' });
        expect(lt.created).toBe(true);

        const edgeIds = await txn.batchInsertEdges([
          {
            sourceId: lt.nodeId,
            targetId: pg.nodeId,
            type: 'COMPARED_WITH',
            properties: { ratio: 74.2, skipped: undefined },
          },
          {
            sourceId: pg.nodeId,
            targetId: lt.nodeId,
            type: 'INSPIRES',
          },
        ]);
        expect(edgeIds).toHaveLength(2);
      });

      const res = await db.query(
        'MATCH (a:Entity)-[r:COMPARED_WITH]->(b:Entity) RETURN a.name AS a, b.name AS b, r.ratio AS ratio'
      );
      expect(res.rows).toHaveLength(1);
      expect(res.rows[0]?.a).toBe('LatticeDB');
      expect(res.rows[0]?.b).toBe('PostgreSQL');
      expect(Number(res.rows[0]?.ratio)).toBeCloseTo(74.2, 4);
    } finally {
      await db.close();
    }
  });

  it('re-ranks GraphRAG retrieveContext candidates by Ebbinghaus recency decay and importance', async () => {
    const db = new Database(path.join(tmpDir, 'recency.ltdb'), { create: true });
    await db.open();
    try {
      await db.createNodeFtsIndex('Memory', 'text');
      const dayMs = 86_400_000;
      const nowMs = 100 * dayMs;

      let freshId = 0n;
      await db.write(async (txn) => {
        const ids = await txn.batchInsertNodes([
          {
            labels: ['Memory'],
            properties: {
              text: 'Hybrid BM25 HNSW search pipeline architecture',
              valid_from: nowMs - 30 * dayMs,
              importance: 0.1,
            },
          },
          {
            labels: ['Memory'],
            properties: {
              text: 'Hybrid BM25 HNSW search pipeline architecture v2',
              valid_from: nowMs,
              importance: 2.0,
            },
          },
        ]);
        freshId = ids[1]!;
      });

      const ctx = await db.retrieveContext({
        query: 'Hybrid BM25 HNSW search pipeline',
        recencyHalfLifeMs: 2 * dayMs,
        referenceTimeMs: nowMs,
        importanceProperty: 'importance',
        importanceWeight: 1.0,
      });
      expect(ctx.nodes).toHaveLength(2);
      expect(ctx.nodes[0]?.id).toBe(freshId);
      expect(ctx.nodes[0]!.score).toBeGreaterThan(ctx.nodes[1]!.score * 10);
    } finally {
      await db.close();
    }
  });
});
