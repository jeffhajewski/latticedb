import { Database, LatticeErrorCode } from '../src';

describe('Moat #1 Temporal Primitives, Provenance Closure, and Pre-Filtered Search', () => {
  test('upsertNodeByKey enforces PropertyIndex and hasVector probes global and scoped vectors', async () => {
    const db = new Database(':memory:', {
      create: true,
      enableVectors: true,
      vectorDimensions: 4,
    });
    await db.open();
    await db.createNodeVectorIndex('Entity', 'scoped_vec', 3, { metric: 'cosine' });

    await expect(
      db.write(async (txn) => {
        await txn.upsertNodeByKey('Entity', 'ext_id', 'e-1', { name: 'Alice' });
      })
    ).rejects.toMatchObject({ code: LatticeErrorCode.Unsupported });

    await db.createNodePropertyIndex('Entity', 'ext_id');

    let aliceId = 0n;
    await db.write(async (txn) => {
      const first = await txn.upsertNodeByKey('Entity', 'ext_id', 'e-1', {
        name: 'Alice',
        temp: 'draft',
        version: 1,
      });
      expect(first.created).toBe(true);
      aliceId = first.nodeId;

      const second = await txn.upsertNodeByKey('Entity', 'ext_id', 'e-1', {
        name: 'Alice Smith',
        temp: null,
        version: 2,
      });
      expect(second.created).toBe(false);
      expect(second.nodeId).toBe(aliceId);

      expect(await txn.hasVector(aliceId, 'embedding')).toBe(false);
      expect(await txn.hasVector(aliceId, 'scoped_vec')).toBe(false);

      await txn.setVector(aliceId, 'embedding', new Float32Array([1, 0, 0, 0]));
      await txn.setVector(aliceId, 'scoped_vec', new Float32Array([0, 1, 0]));

      expect(await txn.hasVector(aliceId, 'embedding')).toBe(true);
      expect(await txn.hasVector(aliceId, 'scoped_vec')).toBe(true);
    });

    await db.write(async (txn) => {
      const node = await txn.getNode(aliceId);
      expect(node?.properties.name).toBe('Alice Smith');
      expect(node?.properties.version).toBe(2n);
      expect('temp' in (node?.properties ?? {})).toBe(false);

      await txn.removeVector(aliceId, 'embedding');
      await txn.removeVector(aliceId, 'scoped_vec');
      expect(await txn.hasVector(aliceId, 'embedding')).toBe(false);
      expect(await txn.hasVector(aliceId, 'scoped_vec')).toBe(false);
    });

    await db.close();
  });

  test('assertTemporalEdge supersedes active relationships and matches Cypher AS OF', async () => {
    const db = new Database(':memory:', { create: true });
    await db.open();

    const t1 = 1_700_000_000_000n;
    const t2 = 1_710_000_000_000n;

    await db.write(async (txn) => {
      const alice = await txn.createNode({ labels: ['Person'], properties: { name: 'Alice' } });
      const stripe = await txn.createNode({ labels: ['Company'], properties: { name: 'Stripe' } });
      const anthropic = await txn.createNode({
        labels: ['Company'],
        properties: { name: 'Anthropic' },
      });

      const r1 = await txn.assertTemporalEdge({
        sourceId: alice.id,
        targetId: stripe.id,
        type: 'WORKS_AT',
        validFromMs: t1,
        properties: { role: 'Engineer' },
      });
      expect(r1.supersededCount).toBe(0);

      const r2 = await txn.assertTemporalEdge({
        sourceId: alice.id,
        targetId: anthropic.id,
        type: 'WORKS_AT',
        validFromMs: t2,
        properties: { role: 'Researcher' },
      });
      expect(r2.supersededCount).toBe(1);
      expect(r2.edgeId).not.toBe(r1.edgeId);
    });

    const cypher = 'MATCH (p:Person)-[:WORKS_AT]->(c:Company) AS OF $ts RETURN c.name AS company';
    const res1 = await db.query(cypher, { ts: t1 + 100n });
    expect(res1.rows.map((r) => r.company)).toEqual(['Stripe']);

    const res2 = await db.query(cypher, { ts: t2 });
    expect(res2.rows.map((r) => r.company)).toEqual(['Anthropic']);

    await db.close();
  });

  test.each(['tombstone', 'hard_delete'] as const)(
    'forgetClosure (%s) invalidates 3-level provenance DAG without FTS or HNSW leakage',
    async (mode) => {
      const db = new Database(':memory:', {
        create: true,
        enableVectors: true,
        vectorDimensions: 4,
      });
      await db.open();
      await db.createNodeFtsIndex('Doc', 'text');

      let msgId = 0n;
      let summaryId = 0n;
      let liveId = 0n;

      await db.write(async (txn) => {
        const msg = await txn.createNode({
          labels: ['Doc'],
          properties: { qid: 'm-1', text: 'confidential project kronos' },
        });
        const chunk = await txn.createNode({
          labels: ['Doc'],
          properties: { qid: 'ch-1', text: 'kronos chunk text' },
        });
        const claim = await txn.createNode({
          labels: ['Doc'],
          properties: { qid: 'cl-1', text: 'claim evidenced by kronos' },
        });
        const summary = await txn.createNode({
          labels: ['Doc'],
          properties: { qid: 's-1', text: 'summary derived from kronos' },
        });
        const live = await txn.createNode({
          labels: ['Doc'],
          properties: { qid: 'live-1', text: 'public architecture guide' },
        });

        msgId = msg.id;
        summaryId = summary.id;
        liveId = live.id;

        await txn.setVector(msg.id, 'embedding', new Float32Array([1, 0, 0, 0]));
        await txn.setVector(chunk.id, 'embedding', new Float32Array([0.98, 0.05, 0, 0]));
        await txn.setVector(claim.id, 'embedding', new Float32Array([0.95, 0.1, 0, 0]));
        await txn.setVector(summary.id, 'embedding', new Float32Array([0.92, 0.15, 0, 0]));
        await txn.setVector(live.id, 'embedding', new Float32Array([0, 0, 1, 0]));

        await txn.createEdge(msg.id, chunk.id, 'HAS_CHUNK');
        await txn.createEdge(claim.id, msg.id, 'EVIDENCED_BY');
        await txn.createEdge(summary.id, claim.id, 'DERIVED_FROM');

        const stats = await txn.forgetClosure([msgId], {
          mode,
          preserveProperty: 'qid',
          timestampMs: 1_750_000_000_000n,
        });
        expect(stats.rootsProcessed).toBe(1);
        expect(stats.derivedAffected).toBe(3);
      });

      const ftsHits = await db.ftsSearch('Doc', 'text', 'kronos', { limit: 10 });
      expect(ftsHits).toHaveLength(0);

      const vecHits = await db.vectorSearch(new Float32Array([1, 0, 0, 0]), { k: 10 });
      expect(vecHits.map((h) => h.nodeId)).toEqual([liveId]);

      await db.read(async (txn) => {
        const node = await txn.getNode(summaryId);
        if (mode === 'hard_delete') {
          expect(node).toBeNull();
        } else {
          expect(node?.properties).toEqual({
            qid: 's-1',
            deleted: true,
            deleted_at: 1_750_000_000_000n,
          });
        }
      });

      await db.close();
    }
  );

  test('pre-filtered search prevents 500-vs-2 tenant starvation and numeric windowing surfaces in-window events', async () => {
    const db = new Database(':memory:', {
      create: true,
      enableVectors: true,
      vectorDimensions: 4,
    });
    await db.open();
    await db.createNodeFtsIndex('Memory', 'text');
    await db.createNodeVectorIndex('Memory', 'emb', 4, { metric: 'cosine' });
    await db.createNodePropertyIndex('Memory', 'tenant_id');

    const tenantBIds: bigint[] = [];
    await db.write(async (txn) => {
      const aVec = new Float32Array([1, 0, 0, 0]);
      for (let i = 0; i < 500; i++) {
        const a = await txn.createNode({
          labels: ['Memory'],
          properties: {
            tenant_id: 'A',
            text: 'aurora storage engine aurora storage engine',
            valid_from: 1_000,
            valid_to: 2_000,
          },
        });
        await txn.setVector(a.id, 'embedding', aVec);
        await txn.setVector(a.id, 'emb', aVec);
      }

      const windows: Array<[number, number]> = [
        [5_000, 6_000],
        [8_000, 9_000],
      ];
      for (let idx = 0; idx < windows.length; idx++) {
        const [vf, vt] = windows[idx]!;
        const bVec = new Float32Array([0.82, 0.57, 0, 0]);
        const b = await txn.createNode({
          labels: ['Memory'],
          properties: {
            tenant_id: 'B',
            text: `aurora storage milestone ${idx}`,
            valid_from: vf,
            valid_to: vt,
          },
        });
        await txn.setVector(b.id, 'embedding', bVec);
        await txn.setVector(b.id, 'emb', bVec);
        tenantBIds.push(b.id);
      }
    });

    const queryVec = new Float32Array([1, 0, 0, 0]);
    const vHits = await db.vectorSearchFiltered(queryVec, 'tenant_id', 'B', {
      k: 5,
      label: 'Memory',
      property: 'emb',
    });
    expect(new Set(vHits.map((h) => h.nodeId))).toEqual(new Set(tenantBIds));

    const fHits = await db.ftsSearchFiltered('Memory', 'text', 'aurora storage', 'tenant_id', 'B', {
      limit: 5,
    });
    expect(new Set(fHits.map((h) => h.nodeId))).toEqual(new Set(tenantBIds));

    const ctx = await db.retrieveContext({
      query: 'aurora storage',
      queryVector: queryVec,
      vectorLabel: 'Memory',
      vectorProperty: 'emb',
      maxNodes: 5,
      filterProperty: 'tenant_id',
      filterValue: 'B',
    });
    expect(new Set(ctx.nodes.map((n) => n.id))).toEqual(new Set(tenantBIds));

    const winCtx = await db.retrieveContext({
      query: 'completely different lexical phrase',
      windowStartMs: 4_800,
      windowEndMs: 6_200,
      windowStrict: true,
      filterProperty: 'tenant_id',
      filterValue: 'B',
    });
    expect(winCtx.nodes.map((n) => n.id)).toEqual([tenantBIds[0]]);

    await db.close();
  });
});
