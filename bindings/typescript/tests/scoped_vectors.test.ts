import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Database, LatticeError, LatticeErrorCode } from '../src';

describe('Scoped per-(Label, property) vector indexes', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-scoped-vec-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('supports multiple declared vector indexes with distinct dimensions and metrics', async () => {
    const dbPath = path.join(tmpDir, 'scoped.ltdb');
    const db = new Database(dbPath, { create: true, enableVectors: false });
    await db.open();
    try {
      await db.createNodeVectorIndex('Doc', 'title_vec', 4, {
        metric: 'cosine',
        m: 16,
        efConstruction: 128,
      });
      await db.createNodeVectorIndex('Doc', 'body_vec', 3, {
        metric: 'euclidean',
        m: 12,
        efConstruction: 100,
      });

      expect(await db.hasNodeVectorIndex('Doc', 'title_vec')).toBe(true);
      expect(await db.hasNodeVectorIndex('Doc', 'body_vec')).toBe(true);
      expect(await db.hasNodeVectorIndex('Doc', 'other')).toBe(false);

      let d1Id = 0n;
      let d2Id = 0n;
      await db.write(async (txn) => {
        const d1 = await txn.createNode({ labels: ['Doc'], properties: { name: 'alpha' } });
        const d2 = await txn.createNode({ labels: ['Doc'], properties: { name: 'beta' } });
        d1Id = d1.id;
        d2Id = d2.id;

        await txn.setVector(d1.id, 'title_vec', new Float32Array([3, 4, 0, 0]));
        await txn.setVector(d2.id, 'title_vec', new Float32Array([0, 0, 1, 0]));
        await txn.setVector(d1.id, 'body_vec', new Float32Array([0, 0, 0]));
        await txn.setVector(d2.id, 'body_vec', new Float32Array([5, 0, 0]));

        const txnHits = await txn.vectorSearch(new Float32Array([4.8, 0, 0]), {
          k: 2,
          label: 'Doc',
          property: 'body_vec',
        });
        expect(txnHits).toHaveLength(2);
        expect(txnHits[0]!.nodeId).toBe(d2.id);
      });

      const titleHits = await db.vectorSearch(new Float32Array([0.6, 0.8, 0, 0]), {
        k: 2,
        label: 'Doc',
        property: 'title_vec',
      });
      expect(titleHits).toHaveLength(2);
      expect(titleHits[0]!.nodeId).toBe(d1Id);
      expect(titleHits[0]!.distance).toBeCloseTo(0.0, 4);

      await db.read(async (txn) => {
        const vec = await txn.getVector(d1Id, 'title_vec');
        expect(vec).not.toBeNull();
        expect(vec![0]).toBeCloseTo(0.6, 5);
        expect(vec![1]).toBeCloseTo(0.8, 5);
      });

      const cypherRes = await db.query(
        'MATCH (d:Doc) WHERE d.body_vec <=> $q < 2.0 RETURN d.name',
        { q: new Float32Array([5, 0, 0]) }
      );
      expect(cypherRes.rows).toHaveLength(1);
      expect(cypherRes.rows[0]!['d.name']).toBe('beta');

      await db.dropNodeVectorIndex('Doc', 'body_vec');
      expect(await db.hasNodeVectorIndex('Doc', 'body_vec')).toBe(false);

      await expect(
        db.vectorSearch(new Float32Array([5, 0, 0]), {
          k: 2,
          label: 'Doc',
          property: 'body_vec',
        })
      ).rejects.toMatchObject({
        code: LatticeErrorCode.Unsupported,
      } satisfies Partial<LatticeError>);
    } finally {
      await db.close();
    }
  });
});
