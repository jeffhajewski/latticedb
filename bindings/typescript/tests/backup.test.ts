import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Database, LatticeError, LatticeErrorCode } from '../src';

describe('Online Hot Backup', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-ts-backup-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('writes a standalone snapshot concurrently with readers and active read transactions', async () => {
    const srcPath = path.join(tmpDir, 'source.ltdb');
    const dstPath = path.join(tmpDir, 'backup.ltdb');

    const db = new Database(srcPath, { create: true });
    await db.open();
    try {
      await db.setAutoCheckpoint(0);
      await db.createNodeFtsIndex('Doc', 'body');
      await db.createNodeVectorIndex('Doc', 'emb', 4, { metric: 'cosine' });

      for (let i = 0; i < 30; i++) {
        await db.write(async (txn) => {
          const node = await txn.createNode({
            labels: ['Doc'],
            properties: { seq: i, body: `async online backup doc ${i}` },
          });
          await txn.setVector(
            node.id,
            'emb',
            new Float32Array([(i % 5) + 1, 0.5, 0.25, 0.125])
          );
        });
      }

      // Active write transaction rejects backup with LockTimeout.
      await db.write(async () => {
        await expect(db.backup(dstPath)).rejects.toMatchObject({
          code: LatticeErrorCode.LockTimeout,
        });
      });

      // Empty or same-path destination fails with InvalidArg.
      await expect(db.backup('')).rejects.toMatchObject({
        code: LatticeErrorCode.InvalidArg,
      });
      await expect(db.backup(srcPath)).rejects.toMatchObject({
        code: LatticeErrorCode.InvalidArg,
      });

      // Keep a read-only transaction open AND run concurrent async reads alongside backup.
      const probe = new Float32Array([1.0, 0.5, 0.25, 0.125]);
      const stats = await db.read(async (roTxn) => {
        const ids = await roTxn.getNodesByLabel('Doc');
        expect(ids).toHaveLength(30);
        const [backupStats, countResult, vecHits] = await Promise.all([
          db.backup(dstPath),
          db.query('MATCH (d:Doc) RETURN count(d) AS cnt'),
          db.vectorSearch(probe, { k: 5, label: 'Doc', property: 'emb' }),
        ]);
        expect(Number(countResult.rows[0]?.cnt)).toBe(30);
        expect(vecHits).toHaveLength(5);
        return backupStats;
      });

      expect(stats.bytesCopied).toBeGreaterThan(0);
      expect(stats.pagesCopied).toBeGreaterThan(0);
      expect(stats.durationNs).toBeGreaterThanOrEqual(0);

      // Post-backup mutation does not appear in snapshot.
      await db.write(async (txn) => {
        await txn.createNode({ labels: ['Doc'], properties: { seq: 999 } });
      });
    } finally {
      await db.close();
    }

    expect(fs.existsSync(dstPath)).toBe(true);
    expect(fs.existsSync(`${dstPath}-wal`)).toBe(false);

    const restored = new Database(dstPath);
    await restored.open();
    try {
      const res = await restored.query('MATCH (d:Doc) RETURN count(d) AS cnt');
      expect(Number(res.rows[0]?.cnt)).toBe(30);
      expect(await restored.hasNodeVectorIndex('Doc', 'emb')).toBe(true);
      const vhits = await restored.vectorSearch(
        new Float32Array([1.0, 0.5, 0.25, 0.125]),
        { k: 5, label: 'Doc', property: 'emb' }
      );
      expect(vhits).toHaveLength(5);
      const fhits = await restored.ftsSearch('Doc', 'body', 'backup', { limit: 10 });
      expect(fhits).toHaveLength(10);
    } finally {
      await restored.close();
    }
  });

  it('backs up an in-memory database to disk', async () => {
    const dstPath = path.join(tmpDir, 'from_memory.ltdb');
    const memDb = new Database(':memory:', { create: true });
    await memDb.open();
    try {
      await memDb.write(async (txn) => {
        await txn.createNode({ labels: ['Mem'], properties: { tag: 'live' } });
      });
      const stats = await memDb.backup(dstPath);
      expect(stats.bytesCopied).toBeGreaterThan(0);
      expect(stats).not.toBeInstanceOf(LatticeError);
    } finally {
      await memDb.close();
    }

    const restored = new Database(dstPath);
    await restored.open();
    try {
      const res = await restored.query('MATCH (m:Mem) RETURN m.tag AS tag');
      expect(res.rows).toEqual([{ tag: 'live' }]);
    } finally {
      await restored.close();
    }
  });
});
