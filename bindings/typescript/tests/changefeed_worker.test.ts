import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  ChangefeedWorker,
  Database,
  LatticeChangesTrimmedError,
  StreamRecord,
  Transaction,
  isLibraryAvailable,
} from '../src';

const describeIfLib = isLibraryAvailable() ? describe : describe.skip;

describeIfLib('ChangefeedWorker', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-worker-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  test('durable offset resume and feedback-loop prevention with ignoreProperties', async () => {
    const dbPath = path.join(tmpDir, 'worker.ltdb');
    const db = new Database(dbPath, {
      create: true,
      enableVectors: true,
      vectorDimensions: 3,
    });
    await db.open();

    try {
      const processedIds: bigint[] = [];
      let a1Id = BigInt(0);

      await db.write(async (txn) => {
        const a1 = await txn.createNode({
          labels: ['Article'],
          properties: { body: 'Reactive graph enrichment' },
        });
        a1Id = a1.id;
        await txn.createNode({
          labels: ['User'],
          properties: { body: 'Ignored label' },
        });
      });

      const enrich = async (events: StreamRecord[], txn: Transaction) => {
        for (const ev of events) {
          const payload = ev.payload as Record<string, unknown>;
          const nid = payload.node_id as bigint;
          processedIds.push(nid);
          await txn.setProperty(nid, 'summary', `enriched-${nid.toString()}`);
          await txn.setVector(nid, 'embedding', new Float32Array([1, 0, 0]));
        }
      };

      const worker1 = new ChangefeedWorker(
        db,
        {
          consumer: 'ts-enricher',
          labels: ['Article'],
          properties: ['body'],
          ignoreProperties: ['summary'],
        },
        enrich
      );

      expect(await worker1.step()).toBe(1);
      expect(processedIds).toEqual([a1Id]);
      const firstOffset = await worker1.currentOffset();
      expect(firstOffset > BigInt(0)).toBe(true);

      // Next step sees the `summary` mutation written by enrich, skips it, and advances offset.
      expect(await worker1.step()).toBe(0);
      expect((await worker1.currentOffset()) > firstOffset).toBe(true);
      expect(await worker1.step()).toBe(0);
      expect(processedIds).toEqual([a1Id]);

      // Restart with a fresh worker using the same consumer offset.
      let a2Id = BigInt(0);
      await db.write(async (txn) => {
        const a2 = await txn.createNode({
          labels: ['Article'],
          properties: { body: 'Second article' },
        });
        a2Id = a2.id;
      });

      const worker2 = new ChangefeedWorker(
        db,
        {
          consumer: 'ts-enricher',
          labels: ['Article'],
          properties: ['body'],
          ignoreProperties: ['summary'],
        },
        enrich
      );
      expect(await worker2.drain()).toBe(1);
      expect(processedIds).toEqual([a1Id, a2Id]);

      await db.read(async (txn) => {
        const n1 = await txn.getNode(a1Id);
        const n2 = await txn.getNode(a2Id);
        expect(n1?.properties.summary).toBe(`enriched-${a1Id.toString()}`);
        expect(n2?.properties.summary).toBe(`enriched-${a2Id.toString()}`);
      });
    } finally {
      await db.close();
    }
  });

  test('handler error rolls back writes and consumer offset', async () => {
    const dbPath = path.join(tmpDir, 'rollback.ltdb');
    const db = new Database(dbPath, { create: true });
    await db.open();

    try {
      let nodeId = BigInt(0);
      await db.write(async (txn) => {
        const n = await txn.createNode({ labels: ['Task'], properties: { title: 'run' } });
        nodeId = n.id;
      });

      const worker = new ChangefeedWorker(
        db,
        { consumer: 'rollback-ts' },
        async (_events, txn) => {
          await txn.setProperty(nodeId, 'enriched', true);
          throw new Error('handler failed');
        }
      );

      await expect(worker.step()).rejects.toThrow('handler failed');
      expect(await db.getStreamOffset('__lattice_changes', 'rollback-ts')).toBeNull();
      await db.read(async (txn) => {
        const n = await txn.getNode(nodeId);
        expect(n?.properties.enriched).toBeUndefined();
      });
    } finally {
      await db.close();
    }
  });

  test('onTrimmed reset policy and background start/stop loop', async () => {
    const dbPath = path.join(tmpDir, 'trimmed.ltdb');
    const db = new Database(dbPath, {
      create: true,
      changefeedRetention: 'last:4',
    });
    await db.open();

    try {
      await db.write(async (txn) => {
        await txn.createNode({ labels: ['Item'], properties: { n: 1 } });
      });

      const strictWorker = new ChangefeedWorker(
        db,
        { consumer: 'trim-ts', kinds: ['node.insert'], onTrimmed: 'error' },
        () => {}
      );
      expect(await strictWorker.step()).toBe(1);

      for (let i = 0; i < 5; i++) {
        await db.write(async (txn) => {
          await txn.createNode({ labels: ['Item'], properties: { n: i + 2 } });
        });
      }
      const removed = await db.trimChangefeed();
      expect(removed > BigInt(0)).toBe(true);

      await expect(strictWorker.step()).rejects.toBeInstanceOf(LatticeChangesTrimmedError);

      const seen: bigint[] = [];
      const resetWorker = new ChangefeedWorker(
        db,
        {
          consumer: 'trim-ts',
          kinds: ['node.insert'],
          onTrimmed: 'reset',
          pollTimeoutMs: 25,
        },
        (events) => {
          for (const ev of events) {
            seen.push(ev.sequence);
          }
        }
      );

      expect(await resetWorker.drain()).toBeGreaterThanOrEqual(1);
      const before = seen.length;

      resetWorker.start();
      await db.write(async (txn) => {
        await txn.createNode({ labels: ['Item'], properties: { n: 99 } });
      });
      const deadline = Date.now() + 2000;
      while (seen.length <= before && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 20));
      }
      await resetWorker.stop();

      expect(seen.length).toBe(before + 1);
      expect(resetWorker.isRunning).toBe(false);
    } finally {
      await db.close();
    }
  });
});
