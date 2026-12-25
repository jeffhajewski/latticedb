import { Database, LatticeErrorCode } from '../src';

describe('Personalized PageRank & GraphRAG Context Retrieval', () => {
  test('personalizedPageRank suppresses noisy super-hubs and respects transaction snapshots', async () => {
    const db = new Database(':memory:', { create: true });
    await db.open();

    let seedAId = 0n;
    let seedBId = 0n;
    let bridgeId = 0n;
    let hubId = 0n;

    await db.write(async (txn) => {
      const seedA = await txn.createNode({ labels: ['Concept'], properties: { name: 'A' } });
      const seedB = await txn.createNode({ labels: ['Concept'], properties: { name: 'B' } });
      const bridge = await txn.createNode({ labels: ['Bridge'], properties: { name: 'Bridge' } });
      const hub = await txn.createNode({ labels: ['Hub'], properties: { name: 'Hub' } });

      seedAId = seedA.id;
      seedBId = seedB.id;
      bridgeId = bridge.id;
      hubId = hub.id;

      await txn.createEdge(seedAId, bridgeId, 'RELATES_TO');
      await txn.createEdge(seedBId, bridgeId, 'RELATES_TO');
      await txn.createEdge(seedAId, hubId, 'MENTIONS');
      await txn.createEdge(seedBId, hubId, 'MENTIONS');

      for (let i = 0; i < 35; i++) {
        const noise = await txn.createNode({ labels: ['Noise'], properties: { idx: i } });
        await txn.createEdge(hubId, noise.id, 'MENTIONS');
      }

      const inTxn = await txn.personalizedPageRank(
        [
          { nodeId: seedAId, weight: 1.0 },
          { nodeId: seedBId, weight: 1.0 },
        ],
        { maxHops: 2, maxResults: 10, penalizeHubs: true }
      );
      expect(inTxn.length).toBeGreaterThanOrEqual(4);
    });

    const ranked = await db.personalizedPageRank([seedAId, seedBId], {
      damping: 0.85,
      epsilon: 1e-5,
      maxHops: 2,
      maxResults: 10,
      penalizeHubs: true,
    });
    const byId = new Map(ranked.map((item) => [item.nodeId, item]));
    expect(byId.get(seedAId)?.isSeed).toBe(true);
    expect(byId.get(seedAId)?.hop).toBe(0);
    expect(byId.get(bridgeId)?.isSeed).toBe(false);
    expect(byId.get(bridgeId)?.hop).toBe(1);
    expect(byId.get(bridgeId)!.score).toBeGreaterThan(byId.get(hubId)!.score);

    await expect(
      db.personalizedPageRank([seedAId], { damping: 1.5 })
    ).rejects.toMatchObject({ code: LatticeErrorCode.InvalidArg });

    await db.close();
  });

  test('retrieveContext fuses FTS + scoped vector + PPR with temporal validity and token budgets', async () => {
    const db = new Database(':memory:', { create: true });
    await db.open();

    await db.createNodeFtsIndex('Memory', 'text');
    await db.createNodeVectorIndex('Memory', 'emb', 4, { metric: 'cosine' });

    let oldId = 0n;
    let curId = 0n;
    let adrId = 0n;

    await db.write(async (txn) => {
      const oldMem = await txn.createNode({
        labels: ['Memory'],
        properties: {
          text: 'Service Orion uses Memcached for rate limiting',
          valid_from: 1000,
          valid_to: 2000,
        },
      });
      await txn.setVector(oldMem.id, 'emb', new Float32Array([1.0, 0.1, 0.0, 0.0]));
      oldId = oldMem.id;

      const curMem = await txn.createNode({
        labels: ['Memory'],
        properties: {
          text: 'Service Orion migrated rate limiting state to LatticeDB',
          valid_from: 2000,
        },
      });
      await txn.setVector(curMem.id, 'emb', new Float32Array([0.95, 0.2, 0.0, 0.0]));
      curId = curMem.id;

      const adr = await txn.createNode({
        labels: ['Decision'],
        properties: { title: 'ADR-77 Local Embedded Rate Limit Store' },
      });
      adrId = adr.id;

      await txn.createEdge(curId, adrId, 'JUSTIFIED_BY', { properties: { score: 0.99 } });
    });

    const ctx = await db.retrieveContext({
      query: 'Service Orion rate limiting',
      queryVector: new Float32Array([1.0, 0.15, 0.0, 0.0]),
      maxHops: 2,
      maxNodes: 10,
      maxTokens: 500,
      activeOnly: true,
    });
    const ids = new Set(ctx.nodes.map((n) => n.id));
    expect(ids.has(oldId)).toBe(false);
    expect(ids.has(curId)).toBe(true);
    expect(ids.has(adrId)).toBe(true);
    expect(ctx.edges).toHaveLength(1);
    expect(ctx.edges[0]?.type).toBe('JUSTIFIED_BY');
    expect(ctx.text).toContain('ADR-77 Local Embedded Rate Limit Store');
    expect(ctx.truncated).toBe(false);

    const past = await db.retrieveContext({
      query: 'Service Orion',
      asOfMs: 1500,
      maxHops: 2,
    });
    const pastIds = new Set(past.nodes.map((n) => n.id));
    expect(pastIds.has(oldId)).toBe(true);
    expect(pastIds.has(curId)).toBe(false);

    const tight = await db.retrieveContext({
      query: 'Service Orion',
      maxTokens: 45,
    });
    expect(tight.truncated).toBe(true);
    expect(tight.nodes).toHaveLength(1);

    await db.close();
  });
});
