import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Database, LatticeQueryError, Span } from '../src';

describe('Spans and Content-Addressed Blobs', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-ts-spans-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('deduplicates blobs, slices zero-copy subspans, indexes FTS, streams ranged reads, and runs blobsGc', async () => {
    const dbPath = path.join(tmpDir, 'spans.ltdb');
    const db = new Database(dbPath, { create: true });
    await db.open();

    const docText =
      '# Agent Run\n' +
      'Repeated system prompt stored once via BLAKE3 content addressing.\n' +
      '## Tool Output\n' +
      'Ranged span reads slice exact bytes without loading entire blobs.\n';

    try {
      await db.createNodeFtsIndex('Step', 'output');

      let fullSpan!: Span;
      let step1Span!: Span;
      let step2Span!: Span;
      let binSpan!: Span;
      let binNodeId!: bigint;
      const rawBin = new Uint8Array([0x00, 0xff, 0x7f, 0x42, 0x99]);

      await db.write(async (txn) => {
        fullSpan = await txn.putBlob(docText, { isText: true });
        const dupSpan = await txn.putBlob(Buffer.from(docText, 'utf8'), { isText: true });
        expect(fullSpan).toBeInstanceOf(Span);
        expect(fullSpan.equals(dupSpan)).toBe(true);
        expect(fullSpan.offset).toBe(0);
        expect(fullSpan.length).toBe(Buffer.byteLength(docText, 'utf8'));

        // Uncommitted staged read inside write transaction
        expect(await txn.readSpanText(fullSpan, { offset: 0, maxLength: 11 })).toBe('# Agent Run');

        const s1 = 'Repeated system prompt stored once via BLAKE3 content addressing.';
        step1Span = fullSpan.slice(docText.indexOf(s1), Buffer.byteLength(s1, 'utf8'));

        const s2 = 'Ranged span reads slice exact bytes without loading entire blobs.';
        step2Span = fullSpan.slice(docText.indexOf(s2), Buffer.byteLength(s2, 'utf8'));

        const runNode = await txn.createNode({
          labels: ['Run'],
          properties: { transcript: fullSpan },
        });
        const n1 = await txn.createNode({
          labels: ['Step'],
          properties: { seq: 1, output: step1Span },
        });
        const n2 = await txn.createNode({
          labels: ['Step'],
          properties: { seq: 2, output: step2Span, pieces: [step1Span, step2Span] },
        });
        await txn.createEdge(runNode.id, n1.id, 'HAS_STEP');
        await txn.createEdge(runNode.id, n2.id, 'HAS_STEP');

        binSpan = await txn.putBlob(rawBin);
        const binNode = await txn.createNode({
          labels: ['Binary'],
          properties: { data: binSpan },
        });
        binNodeId = binNode.id;
      });

      // Packed LPR1 Cypher query decodes tag 9 into Span instances (distinct from plain Map objects)
      const ftsRes = await db.query(
        `MATCH (s:Step)
         WHERE s.output @@ 'BLAKE3'
         RETURN s.seq AS seq, s.output AS sp, byte_size(s.output) AS sz,
                text(s.output) AS txt, fts_highlight(s.output, 'BLAKE3') AS hl`
      );
      expect(ftsRes.rows).toHaveLength(1);
      expect(ftsRes.rows[0]!.seq).toBe(1n);
      expect(ftsRes.rows[0]!.sp).toBeInstanceOf(Span);
      expect((ftsRes.rows[0]!.sp as Span).equals(step1Span)).toBe(true);
      expect(ftsRes.rows[0]!.sz).toBe(BigInt(step1Span.length));
      expect(ftsRes.rows[0]!.txt).toContain('BLAKE3 content addressing');
      expect(String(ftsRes.rows[0]!.hl)).toContain('<em>BLAKE3</em>');

      // Span parameter binding round-trip
      const paramRes = await db.query('RETURN $sp AS sp, text(subspan($sp, 0, 6)) AS head', {
        sp: step2Span,
      });
      expect((paramRes.rows[0]!.sp as Span).equals(step2Span)).toBe(true);
      expect(paramRes.rows[0]!.head).toBe('Ranged');

      // Ranged reads on Database
      expect(await db.readSpanText(step2Span, { offset: 7, maxLength: 10 })).toBe('span reads');
      expect(Array.from(await db.readSpan(binSpan))).toEqual(Array.from(rawBin));

      await db.read(async (txn) => {
        const got = await txn.getProperty(binNodeId, 'data');
        expect(got).toBeInstanceOf(Span);
        expect((got as Span).equals(binSpan)).toBe(true);
      });

      // String operator on Span fails with explicit text() hint
      await expect(
        db.query("MATCH (s:Step) WHERE s.output CONTAINS 'BLAKE3' RETURN s")
      ).rejects.toThrow(LatticeQueryError);
      await expect(
        db.query("MATCH (s:Step) WHERE s.output CONTAINS 'BLAKE3' RETURN s")
      ).rejects.toThrow(/text\(/);

      const gcStats = await db.blobsGc();
      expect(gcStats.chunksCompacted).toBeGreaterThanOrEqual(0);
      expect(gcStats.bytesReclaimed).toBeGreaterThanOrEqual(0);
    } finally {
      await db.close();
    }
  });
});
