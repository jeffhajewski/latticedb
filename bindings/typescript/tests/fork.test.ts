import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Database, LatticeErrorCode } from '../src';

describe('Copy-on-Write Database.fork()', () => {
  test('forks in-memory databases with bidirectional isolation and independent lifetimes', async () => {
    const db = new Database(':memory:', { create: true });
    await db.open();
    await db.createNodeFtsIndex('Memory', 'text');
    await db.createNodeVectorIndex('Memory', 'emb', 4, { metric: 'cosine' });

    let baseId = 0n;
    await db.write(async (txn) => {
      const base = await txn.createNode({
        labels: ['Memory'],
        properties: { text: 'baseline agent observation', valid_from: 1000 },
      });
      baseId = base.id;
      await txn.setVector(baseId, 'emb', new Float32Array([1.0, 0.0, 0.0, 0.0]));
    });

    // Active write transaction blocks fork with LockTimeout
    await db.write(async () => {
      await expect(db.fork()).rejects.toMatchObject({ code: LatticeErrorCode.LockTimeout });
    });

    const forkA = await db.fork();
    const forkB = await forkA.fork();

    await forkA.write(async (txn) => {
      await txn.setProperty(baseId, 'valid_to', 2000);
      const repl = await txn.createNode({
        labels: ['Memory'],
        properties: { text: 'fork A speculative replacement', valid_from: 2000 },
      });
      await txn.setVector(repl.id, 'emb', new Float32Array([0.9, 0.1, 0.0, 0.0]));
    });

    await forkB.query("CREATE (:Memory {text: 'fork B alternative hypothesis', valid_from: 2000})");

    // Close parent before querying forks!
    await db.close();

    const ctxA = await forkA.retrieveContext({ query: 'agent replacement', activeOnly: true });
    expect(ctxA.nodes.some((n) => n.id === baseId)).toBe(false);
    expect(ctxA.nodes.length).toBe(1);

    const resB = await forkB.query('MATCH (m:Memory) RETURN count(m) AS c');
    expect(Number(resB.rows[0]?.c)).toBe(2);

    await forkA.close();
    await forkB.close();
  });

  test('forks file-backed and read-only databases without touching disk across parent checkpoints', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-ts-fork-'));
    const dbPath = path.join(tmpDir, 'parent.lattice');

    try {
      const db = new Database(dbPath, { create: true });
      await db.open();
      await db.write(async (txn) => {
        for (let i = 0; i < 20; i++) {
          await txn.createNode({ labels: ['Doc'], properties: { ver: 1, idx: i } });
        }
      });

      const forked = await db.fork();

      await db.query('MATCH (d:Doc) SET d.ver = 2');
      await db.checkpoint('truncate');
      await db.close();

      await forked.query('CREATE (:Doc {ver: 99, idx: 99})');
      const v1 = await forked.query('MATCH (d:Doc) WHERE d.ver = 1 RETURN count(d) AS c');
      expect(Number(v1.rows[0]?.c)).toBe(20);
      await forked.close();

      const roDb = new Database(dbPath, { readOnly: true });
      await roDb.open();
      const sandbox = await roDb.fork();
      await sandbox.query('CREATE (:Doc {ver: 3, idx: 300})');
      expect(Number((await sandbox.query('MATCH (d:Doc) RETURN count(d) AS c')).rows[0]?.c)).toBe(21);
      expect(Number((await roDb.query('MATCH (d:Doc) RETURN count(d) AS c')).rows[0]?.c)).toBe(20);
      await sandbox.close();
      await roDb.close();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
