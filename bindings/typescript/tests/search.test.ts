import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Database } from '../src';

describe('Unified Multi-Field Hybrid & Graph-Aware Database.search', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-ts-search-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('supports cross-field BM25F, quorum WAND, hybrid vector RRF, graph authority, parent dedup, and Span snippets', async () => {
    const dbPath = path.join(tmpDir, 'search.ltdb');
    const db = new Database(dbPath, {
      create: true,
      enableVectors: true,
      vectorDimensions: 4,
    });
    await db.open();

    try {
      await db.createNodeFtsIndex('Symbol', 'name');
      await db.createNodeFtsIndex('Symbol', 'summary');
      await db.createNodeFtsIndex('Symbol', 'body');

      let canonicalId!: bigint;
      let siblingId!: bigint;

      await db.write(async (txn) => {
        const fileCore = await txn.createNode({
          labels: ['File'],
          properties: { path: 'src/overlay.zig' },
        });
        const fileTest = await txn.createNode({
          labels: ['File'],
          properties: { path: 'tests/mock.zig' },
        });

        const canSpan = await txn.putBlob(
          'state machine executing readonly overlay replay across committed pages',
          { isText: true }
        );
        const canonical = await txn.createNode({
          labels: ['Symbol'],
          properties: {
            name: 'vfs_overlay_engine',
            summary: 'Coordinates checkpoint recovery',
            body: canSpan,
          },
        });
        canonicalId = canonical.id;
        await txn.createEdge(fileCore.id, canonical.id, 'DEFINES');

        const sibSpan = await txn.putBlob(
          'sibling helper executing readonly overlay replay step two',
          { isText: true }
        );
        const sibling = await txn.createNode({
          labels: ['Symbol'],
          properties: {
            name: 'vfs_overlay_chunk_2',
            summary: 'Internal sibling chunk',
            body: sibSpan,
          },
        });
        siblingId = sibling.id;
        await txn.createEdge(fileCore.id, sibling.id, 'DEFINES');

        const mockSpan = await txn.putBlob('mock readonly overlay replay', { isText: true });
        const mockNode = await txn.createNode({
          labels: ['Symbol'],
          properties: {
            name: 'mock_overlay_stub',
            summary: 'Tiny test stub',
            body: mockSpan,
          },
        });
        await txn.createEdge(fileTest.id, mockNode.id, 'DEFINES');

        for (let i = 0; i < 16; i++) {
          const caller = await txn.createNode({ labels: ['Caller'] });
          await txn.createEdge(caller.id, canonical.id, 'CALLS');
        }

        await txn.setVector(canonical.id, 'embedding', new Float32Array([1.0, 0.0, 0.0, 0.0]));
        await txn.setVector(sibling.id, 'embedding', new Float32Array([0.9, 0.1, 0.0, 0.0]));
        await txn.setVector(mockNode.id, 'embedding', new Float32Array([0.8, 0.2, 0.0, 0.0]));
      });

      const crossHits = await db.search('vfs checkpoint committed', {
        label: 'Symbol',
        minShouldMatch: 1.0,
        enableVector: false,
      });
      expect(crossHits).toHaveLength(1);
      expect(crossHits[0]!.nodeId).toBe(canonicalId);

      const hybridHits = await db.search('how does readonly overlay replay safely', {
        label: 'Symbol',
        fields: { name: 4.0, summary: 2.0, body: 1.0 },
        minShouldMatch: 0.45,
        authorityWeight: 0.25,
        authorityEdge: 'CALLS',
        parentEdge: 'DEFINES',
        maxPerParent: 1,
        queryVector: new Float32Array([1.0, 0.0, 0.0, 0.0]),
        highlightProperty: 'body',
        limit: 5,
      });
      expect(hybridHits.length).toBeGreaterThanOrEqual(1);
      expect(hybridHits[0]!.nodeId).toBe(canonicalId);
      expect(hybridHits[0]!.snippet).toContain('<em>');
      expect(hybridHits.some((h) => h.nodeId === siblingId)).toBe(false);

      // 3. Last-token B+Tree prefix autocomplete + ordered range & IN pre-filters
      await db.createNodePropertyIndex('Symbol', 'updated_at');
      await db.createNodePropertyIndex('Symbol', 'tier');
      await db.write(async (txn) => {
        await txn.setProperty(canonicalId, 'updated_at', 250);
        await txn.setProperty(canonicalId, 'tier', 'critical');
        await txn.setProperty(siblingId, 'updated_at', 260);
        await txn.setProperty(siblingId, 'tier', 'helper');
      });

      const prefixHits = await db.search('checkpoint vfs_overl', {
        label: 'Symbol',
        minShouldMatch: 1.0,
        fuzzyFallback: false,
        prefixLastToken: true,
        enableVector: false,
      });
      expect(prefixHits).toHaveLength(1);
      expect(prefixHits[0]!.nodeId).toBe(canonicalId);

      const rangeHits = await db.search('readonly overlay', {
        label: 'Symbol',
        filterProperty: 'updated_at',
        filterMin: 200,
        filterMax: 300,
        scoreCalibrationWeight: 0.5,
        queryVector: new Float32Array([1.0, 0.0, 0.0, 0.0]),
      });
      expect(rangeHits.map((h) => h.nodeId)).toEqual([canonicalId, siblingId]);

      const inHits = await db.search('overlay', {
        label: 'Symbol',
        filterProperty: 'tier',
        filterIn: ['critical'],
        enableVector: false,
      });
      expect(inHits.map((h) => h.nodeId)).toEqual([canonicalId]);
    } finally {
      await db.close();
    }
  });
});
