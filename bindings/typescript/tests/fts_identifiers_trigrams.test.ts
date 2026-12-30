import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Database } from '../src';

describe('FTS Identifier Sub-Tokenization, Stemming, and Trigrams', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-ts-fts-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('splits snake_case and camelCase identifiers and stems words by default', async () => {
    const dbPath = path.join(tmpDir, 'default_fts.ltdb');
    const db = new Database(dbPath, { create: true });
    await db.open();

    try {
      await db.createNodeFtsIndex('Endpoint', 'name');
      let v2Id!: bigint;
      let v1Id!: bigint;
      let camelId!: bigint;

      await db.write(async (txn) => {
        v2Id = (await txn.createNode({
          labels: ['Endpoint'],
          properties: { name: 'api_purchaseorder_2' },
        })).id;
        v1Id = (await txn.createNode({
          labels: ['Endpoint'],
          properties: { name: 'api_purchaseorder_1' },
        })).id;
        camelId = (await txn.createNode({
          labels: ['Endpoint'],
          properties: { name: 'parseXMLPurchaseOrders2' },
        })).id;
      });

      const subHits = await db.ftsSearch('Endpoint', 'name', 'purchaseorder');
      expect(new Set(subHits.map((h) => h.nodeId))).toEqual(new Set([v1Id, v2Id]));

      const exactHits = await db.ftsSearch('Endpoint', 'name', 'api_purchaseorder_2');
      expect(exactHits.map((h) => h.nodeId)).toEqual([v2Id]);

      const stemHits = await db.ftsSearch('Endpoint', 'name', 'purchasing orders');
      expect(stemHits.map((h) => h.nodeId)).toEqual([camelId]);
    } finally {
      await db.close();
    }
  });

  it('indexes 3-byte trigrams with preset=code for unseparated substring queries', async () => {
    const dbPath = path.join(tmpDir, 'trigram_fts.ltdb');
    const db = new Database(dbPath, { create: true });
    await db.open();

    let exactId!: bigint;
    let compoundId!: bigint;
    let queryId!: bigint;

    try {
      await db.createNodeFtsIndex('Code', 'symbol', { preset: 'code' });
      await db.write(async (txn) => {
        exactId = (await txn.createNode({
          labels: ['Code'],
          properties: { symbol: 'order service' },
        })).id;
        compoundId = (await txn.createNode({
          labels: ['Code'],
          properties: { symbol: 'api_purchaseorder_2' },
        })).id;
        queryId = (await txn.createNode({
          labels: ['Code'],
          properties: { symbol: 'api_querybuilder_2' },
        })).id;
        await txn.createNode({
          labels: ['Code'],
          properties: { symbol: 'cord murder mystery' },
        });
      });

      const orderHits = await db.ftsSearch('Code', 'symbol', 'order');
      expect(orderHits.map((h) => h.nodeId)).toEqual([exactId, compoundId]);
      expect(orderHits[0]!.score).toBeGreaterThan(orderHits[1]!.score);

      const queryHits = await db.ftsSearch('Code', 'symbol', 'query');
      expect(queryHits.map((h) => h.nodeId)).toEqual([queryId]);

      const infixHits = await db.ftsSearch('Code', 'symbol', '*chaseord*');
      expect(infixHits.map((h) => h.nodeId)).toEqual([compoundId]);
    } finally {
      await db.close();
    }
  });
});
