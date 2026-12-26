import { Database } from '../src';

describe('Declarative AutoEmbedder Pipeline', () => {
  test('backfills existing nodes, syncs live mutations, clears removed text, and prevents feedback loops', async () => {
    const db = new Database(':memory:', { create: true });
    await db.open();

    const calls: string[] = [];
    const embed = async (text: string): Promise<Float32Array> => {
      calls.push(text);
      if (text.toLowerCase().includes('graph')) {
        return new Float32Array([1.0, 0.0, 0.0, 0.0]);
      }
      if (text.toLowerCase().includes('vector')) {
        return new Float32Array([0.0, 1.0, 0.0, 0.0]);
      }
      return new Float32Array([0.0, 0.0, 1.0, 0.0]);
    };

    let n1Id = 0n;
    await db.write(async (txn) => {
      const n1 = await txn.createNode({
        labels: ['Article'],
        properties: { title: 'Graph Storage', body: 'B+Tree pages' },
      });
      n1Id = n1.id;
    });

    const pipeline = await db.autoEmbed({
      label: 'Article',
      sourceProperty: ['title', 'body'],
      vectorProperty: 'body_vec',
      dimensions: 4,
      embedder: embed,
    });

    expect(await db.hasNodeVectorIndex('Article', 'body_vec')).toBe(true);
    expect(await pipeline.backfill()).toBe(1);
    expect(await pipeline.backfill()).toBe(0);

    await pipeline.drain();
    calls.length = 0;

    let n2Id = 0n;
    await db.write(async (txn) => {
      const n2 = await txn.createNode({
        labels: ['Article'],
        properties: { title: 'Vector Search', body: 'Scoped HNSW' },
      });
      n2Id = n2.id;
    });

    await pipeline.drain();
    expect(calls).toEqual(['Vector Search\n\nScoped HNSW']);

    // Drain again: pipeline's own body_vec write must NOT re-trigger embedding!
    calls.length = 0;
    await pipeline.drain();
    expect(calls).toEqual([]);

    const hits = await db.vectorSearch(new Float32Array([0.0, 1.0, 0.0, 0.0]), {
      k: 2,
      label: 'Article',
      property: 'body_vec',
    });
    expect(hits[0]?.nodeId).toBe(n2Id);

    // Removing source properties clears the stale vector automatically
    await db.write(async (txn) => {
      await txn.setProperty(n2Id, 'title', null);
      await txn.setProperty(n2Id, 'body', null);
    });
    await pipeline.drain();

    await db.read(async (rtxn) => {
      expect(await rtxn.getVector(n2Id, 'body_vec')).toBeNull();
      expect(await rtxn.getVector(n1Id, 'body_vec')).not.toBeNull();
    });

    await db.close();
  });
});
