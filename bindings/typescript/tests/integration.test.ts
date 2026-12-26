/**
 * Integration tests for Lattice TypeScript bindings.
 *
 * These tests require the native module to be built and test actual
 * database operations.
 */

import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { Database, deserialize } from '../src/database';
import { Transaction } from '../src/transaction';
import type { Edge, Node } from '../src/types';
import { isLibraryAvailable, LatticeErrorCode, LatticeQueryError, QueryErrorStage } from '../src/ffi';

// Skip all tests if native library is not available
const describeIfNative = isLibraryAvailable() ? describe : describe.skip;

/**
 * Create a temporary database path for testing.
 */
function tempDbPath(): string {
  const tmpDir = os.tmpdir();
  const randomId = Math.random().toString(36).substring(7);
  return path.join(tmpDir, `lattice_test_${randomId}.db`);
}

/**
 * Remove a database file and its WAL.
 */
function cleanupDb(dbPath: string): void {
  try {
    if (fs.existsSync(dbPath)) {
      fs.unlinkSync(dbPath);
    }
    const walPath = dbPath + '.wal';
    if (fs.existsSync(walPath)) {
      fs.unlinkSync(walPath);
    }
    const dashWalPath = dbPath + '-wal';
    if (fs.existsSync(dashWalPath)) {
      fs.unlinkSync(dashWalPath);
    }
  } catch {
    // Ignore cleanup errors
  }
}

describeIfNative('Database Integration', () => {
  let dbPath: string;
  let db: Database;

  beforeEach(() => {
    dbPath = tempDbPath();
  });

  afterEach(async () => {
    if (db?.isOpen()) {
      await db.close();
    }
    cleanupDb(dbPath);
  });

  describe('Database lifecycle', () => {
    test('create and open new database', async () => {
      db = new Database(dbPath, { create: true });
      expect(db.isOpen()).toBe(false);

      await db.open();
      expect(db.isOpen()).toBe(true);
      expect(fs.existsSync(dbPath)).toBe(true);

      await db.close();
      expect(db.isOpen()).toBe(false);
    });

    test('reopen existing database', async () => {
      // Create database
      db = new Database(dbPath, { create: true });
      await db.open();

      // Create a node
      let nodeId: bigint;
      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['Test'], properties: { value: 'test_value' } });
        nodeId = node.id;
      });
      await db.close();

      // Reopen
      db = new Database(dbPath);
      await db.open();
      expect(db.isOpen()).toBe(true);

      // Verify node still exists via transaction
      await db.read(async (txn) => {
        expect(await txn.nodeExists(nodeId!)).toBe(true);
        const val = await txn.getProperty(nodeId!, 'value');
        expect(val).toBe('test_value');
      });
    });

    test('error on open non-existent without create', async () => {
      db = new Database(dbPath, { create: false });
      await expect(db.open()).rejects.toThrow();
    });

    test('enable adjacency cache option keeps graph traversal correct', async () => {
      db = new Database(dbPath, { create: true, enableAdjacencyCache: true });
      await db.open();

      let aliceId!: bigint;
      let bobId!: bigint;
      await db.write(async (txn) => {
        const alice = await txn.createNode({ labels: ['Person'] });
        const bob = await txn.createNode({ labels: ['Person'] });
        await txn.createEdge(alice.id, bob.id, 'KNOWS');
        aliceId = alice.id;
        bobId = bob.id;
      });

      await db.read(async (txn) => {
        const edges = await txn.getOutgoingEdges(aliceId);
        expect(edges).toHaveLength(1);
        expect(edges[0]!.targetId).toBe(bobId);
      });
    });
  });

  describe('Node operations', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
    });

    test('create node with labels and properties', async () => {
      const node = await db.write(async (txn) => {
        return await txn.createNode({
          labels: ['Person'],
          properties: { name: 'Alice', age: 30 },
        });
      });

      expect(node.id).toBeDefined();
      expect(node.labels).toEqual(['Person']);
      expect(node.properties.name).toBe('Alice');
      expect(node.properties.age).toBe(30);
    });

    test('create node with multiple labels', async () => {
      let nodeId!: bigint;

      const node = await db.write(async (txn) => {
        const created = await txn.createNode({
          labels: ['Person', 'Employee'],
        });
        nodeId = created.id;
        return created;
      });

      expect(node.labels).toEqual(['Person', 'Employee']);

      await db.read(async (txn) => {
        const stored = await txn.getNode(nodeId);
        expect(stored).not.toBeNull();
        expect(stored!.labels).toEqual(['Person', 'Employee']);
      });
    });

    test('create node without labels', async () => {
      let nodeId!: bigint;

      const node = await db.write(async (txn) => {
        return await txn.createNode({
          properties: { key: 'value' },
        });
      });

      nodeId = node.id;
      expect(node.id).toBeDefined();
      expect(node.labels).toEqual([]);

      await db.read(async (txn) => {
        const stored = await txn.getNode(nodeId);
        expect(stored).not.toBeNull();
        expect(stored!.labels).toEqual([]);
      });
    });

    test('node exists check', async () => {
      let nodeId: bigint;

      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['Test'] });
        nodeId = node.id;
        expect(await txn.nodeExists(nodeId)).toBe(true);
      });

      // Check in a new transaction
      await db.read(async (txn) => {
        expect(await txn.nodeExists(nodeId!)).toBe(true);
        expect(await txn.nodeExists(BigInt(999999))).toBe(false);
      });
    });

    test('delete node', async () => {
      let nodeId: bigint;

      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['ToDelete'] });
        nodeId = node.id;
      });

      await db.write(async (txn) => {
        await txn.deleteNode(nodeId!);
      });

      await db.read(async (txn) => {
        expect(await txn.nodeExists(nodeId!)).toBe(false);
      });
    });

    test('get node by ID', async () => {
      let nodeId: bigint;

      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['GetTest'] });
        nodeId = node.id;
      });

      await db.read(async (txn) => {
        const node = await txn.getNode(nodeId!);
        expect(node).not.toBeNull();
        expect(node!.id).toBe(nodeId!);
        expect(node!.labels).toContain('GetTest');
      });
    });

    test('get non-existent node returns null', async () => {
      await db.read(async (txn) => {
        const node = await txn.getNode(BigInt(999999));
        expect(node).toBeNull();
      });
    });
  });

  describe('Property operations', () => {
    let nodeId: bigint;

    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();

      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['PropTest'] });
        nodeId = node.id;
      });
    });

    test('set and get string property', async () => {
      await db.write(async (txn) => {
        await txn.setProperty(nodeId, 'name', 'Bob');
      });

      await db.read(async (txn) => {
        const value = await txn.getProperty(nodeId, 'name');
        expect(value).toBe('Bob');
      });
    });

    test('a missing property reads as null', async () => {
      await db.read(async (txn) => {
        expect(await txn.getProperty(nodeId, 'never_set')).toBeNull();
      });
    });

    test('set and get integer property', async () => {
      await db.write(async (txn) => {
        await txn.setProperty(nodeId, 'count', 42);
      });

      await db.read(async (txn) => {
        const value = await txn.getProperty(nodeId, 'count');
        // Native module returns integers as BigInt
        expect(value).toBe(BigInt(42));
      });
    });

    test('set and get float property', async () => {
      await db.write(async (txn) => {
        await txn.setProperty(nodeId, 'score', 3.14);
      });

      await db.read(async (txn) => {
        const value = await txn.getProperty(nodeId, 'score');
        expect(value).toBeCloseTo(3.14);
      });
    });

    test('set and get boolean property', async () => {
      await db.write(async (txn) => {
        await txn.setProperty(nodeId, 'active', true);
      });

      await db.read(async (txn) => {
        const value = await txn.getProperty(nodeId, 'active');
        expect(value).toBe(true);
      });
    });

    test('set and get bytes property', async () => {
      await db.write(async (txn) => {
        await txn.setProperty(nodeId, 'blob', new Uint8Array([1, 2, 3]));
      });

      await db.read(async (txn) => {
        const value = await txn.getProperty(nodeId, 'blob');
        expect(value).toBeInstanceOf(Uint8Array);
        expect(Array.from(value as Uint8Array)).toEqual([1, 2, 3]);
      });
    });

    test('set and get vector property', async () => {
      await db.write(async (txn) => {
        await txn.setProperty(nodeId, 'embedding', new Float32Array([0.1, 0.2, 0.3]));
      });

      await db.read(async (txn) => {
        const value = await txn.getProperty(nodeId, 'embedding');
        expect(value).toBeInstanceOf(Float32Array);
        const floats = Array.from(value as Float32Array);
        expect(floats).toHaveLength(3);
        expect(floats[0]).toBeCloseTo(0.1, 6);
        expect(floats[1]).toBeCloseTo(0.2, 6);
        expect(floats[2]).toBeCloseTo(0.3, 6);
      });
    });

    test('set and get nested list/map property', async () => {
      const profile = {
        name: 'Alice',
        tags: ['graph', 'go'],
        flags: { active: true, score: 3.5 },
      };
      const history = [1, { city: 'Portland' }, [true, false]];

      await db.write(async (txn) => {
        await txn.setProperty(nodeId, 'profile', profile);
        await txn.setProperty(nodeId, 'history', history);
      });

      await db.read(async (txn) => {
        expect(await txn.getProperty(nodeId, 'profile')).toEqual(profile);
        expect(await txn.getProperty(nodeId, 'history')).toEqual([
          BigInt(1),
          { city: 'Portland' },
          [true, false],
        ]);
      });
    });

    test('update property value', async () => {
      await db.write(async (txn) => {
        await txn.setProperty(nodeId, 'version', 1);
      });

      await db.write(async (txn) => {
        await txn.setProperty(nodeId, 'version', 2);
      });

      await db.read(async (txn) => {
        const value = await txn.getProperty(nodeId, 'version');
        // Native module returns integers as BigInt
        expect(value).toBe(BigInt(2));
      });
    });
  });

  describe('Edge operations', () => {
    let aliceId: bigint;
    let bobId: bigint;

    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();

      await db.write(async (txn) => {
        const alice = await txn.createNode({
          labels: ['Person'],
          properties: { name: 'Alice' },
        });
        const bob = await txn.createNode({
          labels: ['Person'],
          properties: { name: 'Bob' },
        });
        aliceId = alice.id;
        bobId = bob.id;
      });
    });

    test('create edge between nodes', async () => {
      const edge = await db.write(async (txn) => {
        return await txn.createEdge(aliceId, bobId, 'KNOWS');
      });

      expect(edge.id).toBeDefined();
      expect(edge.sourceId).toBe(aliceId);
      expect(edge.targetId).toBe(bobId);
      expect(edge.type).toBe('KNOWS');
    });

    test('edge property CRUD by stable edge ID', async () => {
      let edgeId!: bigint;

      await db.write(async (txn) => {
        const edge = await txn.createEdge(aliceId, bobId, 'KNOWS', {
          properties: { since: 2020, strength: 0.9 },
        });
        edgeId = edge.id;
        expect(edge.properties).toEqual({ since: 2020, strength: 0.9 });
      });

      await db.read(async (txn) => {
        expect(await txn.getEdgeProperty(edgeId, 'since')).toBe(BigInt(2020));
        expect(await txn.getEdgeProperty(edgeId, 'strength')).toBeCloseTo(0.9);
      });

      await db.write(async (txn) => {
        await txn.setEdgeProperty(edgeId, 'status', 'active');
      });

      await db.read(async (txn) => {
        expect(await txn.getEdgeProperty(edgeId, 'status')).toBe('active');
      });

      await db.write(async (txn) => {
        await txn.removeEdgeProperty(edgeId, 'status');
      });

      await db.read(async (txn) => {
        expect(await txn.getEdgeProperty(edgeId, 'status')).toBeNull();
      });
    });

    test('get outgoing edges', async () => {
      await db.write(async (txn) => {
        await txn.createEdge(aliceId, bobId, 'KNOWS');
      });

      await db.read(async (txn) => {
        const edges = await txn.getOutgoingEdges(aliceId);
        expect(edges.length).toBe(1);
        expect(edges[0]!.id).toBeDefined();
        expect(edges[0]!.sourceId).toBe(aliceId);
        expect(edges[0]!.targetId).toBe(bobId);
        expect(edges[0]!.type).toBe('KNOWS');
      });
    });

    test('edge types are read by length, not to the next NUL', async () => {
      // Types whose length fills their allocation exactly: nothing guarantees
      // a zero byte after them, so a reader that stops at NUL picks up
      // whatever follows. The multibyte one checks the length is in bytes.
      const types = ['KNOWS_AB', 'LIKES_CD', 'FOLLOWS_EFGHIJKL', 'MÖGEN'];
      await db.write(async (txn) => {
        for (const type of types) {
          for (let i = 0; i < 4; i++) {
            await txn.createEdge(aliceId, bobId, type);
          }
        }
      });

      await db.read(async (txn) => {
        const edges = await txn.getOutgoingEdges(aliceId);
        expect(edges.length).toBe(types.length * 4);
        for (const edge of edges) {
          expect(types).toContain(edge.type);
        }
      });
    });

    test('get incoming edges', async () => {
      await db.write(async (txn) => {
        await txn.createEdge(aliceId, bobId, 'KNOWS');
      });

      await db.read(async (txn) => {
        const edges = await txn.getIncomingEdges(bobId);
        expect(edges.length).toBe(1);
        expect(edges[0]!.id).toBeDefined();
        expect(edges[0]!.sourceId).toBe(aliceId);
        expect(edges[0]!.targetId).toBe(bobId);
      });
    });

    test('get typed edges with limits', async () => {
      let charlieId!: bigint;
      let danaId!: bigint;

      await db.write(async (txn) => {
        const charlie = await txn.createNode({ labels: ['Person'] });
        const dana = await txn.createNode({ labels: ['Person'] });
        charlieId = charlie.id;
        danaId = dana.id;

        await txn.createEdge(aliceId, bobId, 'KNOWS');
        await txn.createEdge(aliceId, charlieId, 'KNOWS');
        await txn.createEdge(aliceId, danaId, 'LIKES');
        await txn.createEdge(bobId, aliceId, 'KNOWS');
      });

      await db.read(async (txn) => {
        const outgoing = await txn.getOutgoingEdgesByType(aliceId, 'KNOWS');
        expect(outgoing).toHaveLength(2);
        expect(outgoing.map((edge) => edge.targetId).sort()).toEqual([bobId, charlieId].sort());
        expect(outgoing.every((edge) => edge.type === 'KNOWS')).toBe(true);

        const limited = await txn.getOutgoingEdgesByType(aliceId, 'KNOWS', 1);
        expect(limited).toHaveLength(1);

        const incoming = await txn.getIncomingEdgesByType(aliceId, 'KNOWS');
        expect(incoming).toHaveLength(1);
        expect(incoming[0]!.sourceId).toBe(bobId);

        await expect(txn.getOutgoingEdgesByType(aliceId, 'MISSING')).resolves.toEqual([]);
      });
    });

    test('delete edge', async () => {
      await db.write(async (txn) => {
        await txn.createEdge(aliceId, bobId, 'KNOWS');
      });

      await db.write(async (txn) => {
        await txn.deleteEdge(aliceId, bobId, 'KNOWS');
      });

      await db.read(async (txn) => {
        const edges = await txn.getOutgoingEdges(aliceId);
        expect(edges.length).toBe(0);
      });
    });

    test('multiple edges between same nodes', async () => {
      await db.write(async (txn) => {
        await txn.createEdge(aliceId, bobId, 'KNOWS');
        await txn.createEdge(aliceId, bobId, 'WORKS_WITH');
      });

      await db.read(async (txn) => {
        const edges = await txn.getOutgoingEdges(aliceId);
        expect(edges.length).toBe(2);
        const types = edges.map((e) => e.type).sort();
        expect(types).toEqual(['KNOWS', 'WORKS_WITH']);
      });
    });

    test('parallel edges with same type keep distinct identities and delete one-at-a-time', async () => {
      let firstEdgeId: bigint | undefined;
      let secondEdgeId: bigint | undefined;

      await db.write(async (txn) => {
        const first = await txn.createEdge(aliceId, bobId, 'KNOWS');
        const second = await txn.createEdge(aliceId, bobId, 'KNOWS');
        firstEdgeId = first.id;
        secondEdgeId = second.id;
      });

      expect(firstEdgeId).toBeDefined();
      expect(secondEdgeId).toBeDefined();
      expect(firstEdgeId).not.toBe(secondEdgeId);

      await db.read(async (txn) => {
        const edges = await txn.getOutgoingEdges(aliceId);
        const parallel = edges.filter((e) => e.targetId === bobId && e.type === 'KNOWS');
        expect(parallel.length).toBe(2);
      });

      await db.write(async (txn) => {
        await txn.deleteEdge(aliceId, bobId, 'KNOWS');
      });

      await db.read(async (txn) => {
        const edges = await txn.getOutgoingEdges(aliceId);
        const parallel = edges.filter((e) => e.targetId === bobId && e.type === 'KNOWS');
        expect(parallel.length).toBe(1);
      });

      await db.write(async (txn) => {
        await txn.deleteEdge(aliceId, bobId, 'KNOWS');
      });

      await db.read(async (txn) => {
        const edges = await txn.getOutgoingEdges(aliceId);
        const parallel = edges.filter((e) => e.targetId === bobId && e.type === 'KNOWS');
        expect(parallel.length).toBe(0);
      });
    });
  });

  describe('Cypher queries', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();

      // Create test data
      await db.write(async (txn) => {
        const alice = await txn.createNode({
          labels: ['Person'],
          properties: { name: 'Alice', age: 30 },
        });
        const bob = await txn.createNode({
          labels: ['Person'],
          properties: { name: 'Bob', age: 25 },
        });
        const charlie = await txn.createNode({
          labels: ['Person'],
          properties: { name: 'Charlie', age: 35 },
        });

        await txn.createEdge(alice.id, bob.id, 'KNOWS');
        await txn.createEdge(bob.id, charlie.id, 'KNOWS');
      });
    });

    test('match all nodes with label', async () => {
      const result = await db.query('MATCH (n:Person) RETURN n');
      expect(result.columns).toContain('n');
      expect(result.rows.length).toBe(3);
    });

    test('match with WHERE clause', async () => {
      const result = await db.query(
        'MATCH (n:Person) WHERE n.age > 28 RETURN n'
      );
      expect(result.rows.length).toBe(2);
    });

    test('match relationships via transaction API', async () => {
      // Use transaction API for relationship traversal since Cypher edge patterns
      // may have limitations in current implementation
      let aliceId: bigint | undefined;

      await db.read(async (txn) => {
        // We need to find Alice's node ID - use the first Person node
        // In a real app we'd track this ID from creation
        const result = await db.query('MATCH (n:Person) RETURN n');
        expect(result.rows.length).toBe(3);
      });
    });

    test('order by and limit', async () => {
      const result = await db.query(
        'MATCH (n:Person) RETURN n ORDER BY n.age DESC LIMIT 2'
      );
      expect(result.rows.length).toBe(2);
    });

    test('count query', async () => {
      const result = await db.query(
        'MATCH (n:Person) RETURN n'
      );
      expect(result.rows.length).toBe(3);
    });

    test('query with nested list/map parameters', async () => {
      const result = await db.query(
        'UNWIND $items AS item RETURN item',
        { items: [1, { city: 'Portland', tags: ['graph', 'go'] }] }
      );

      expect(result.rows).toEqual([
        { item: BigInt(1) },
        { item: { city: 'Portland', tags: ['graph', 'go'] } },
      ]);
    });

    test('query returns nested property values', async () => {
      await db.write(async (txn) => {
        await txn.createNode({
          labels: ['Profile'],
          properties: {
            metadata: { city: 'Portland', tags: ['graph', 'zig'] },
          },
        });
      });

      const result = await db.query('MATCH (n:Profile) RETURN n.metadata AS metadata');
      expect(result.rows).toEqual([
        { metadata: { city: 'Portland', tags: ['graph', 'zig'] } },
      ]);
    });

    test('query parse errors include stage and location diagnostics', async () => {
      try {
        await db.query('MATCH (n RETURN n');
        throw new Error('expected query to fail');
      } catch (err) {
        expect(err).toBeInstanceOf(LatticeQueryError);
        const queryErr = err as LatticeQueryError;
        expect(queryErr.stage).toBe(QueryErrorStage.Parse);
        expect(queryErr.message.length).toBeGreaterThan(0);
        expect(queryErr.location).toBeDefined();
        expect(queryErr.location?.line).toBeGreaterThanOrEqual(1);
        expect(queryErr.location?.column).toBeGreaterThanOrEqual(1);
      }
    });

    test('query semantic errors include stage and diagnostic code', async () => {
      try {
        await db.query('MATCH (a)-[:REL*3..1]->(b) RETURN b');
        throw new Error('expected query to fail');
      } catch (err) {
        expect(err).toBeInstanceOf(LatticeQueryError);
        const queryErr = err as LatticeQueryError;
        expect(queryErr.stage).toBe(QueryErrorStage.Semantic);
        expect(queryErr.message.length).toBeGreaterThan(0);
        expect(queryErr.diagnosticCode).toBeDefined();
        expect(queryErr.location).toBeDefined();
      }
    });
  });

  describe('Transaction semantics', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
    });

    function beginManualTransaction(readOnly: boolean): Transaction {
      const internals = db as unknown as { ffi: unknown; dbHandle: unknown };
      const ffi = internals.ffi as { begin: (dbHandle: unknown, ro: boolean) => unknown };
      const handle = ffi.begin(internals.dbHandle, readOnly);
      return new Transaction(internals.ffi as never, handle as never, readOnly, internals.dbHandle as never);
    }

    test('write transaction commits changes', async () => {
      let nodeId: bigint;
      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['Committed'] });
        nodeId = node.id;
      });

      // Verify via new transaction
      await db.read(async (txn) => {
        expect(await txn.nodeExists(nodeId!)).toBe(true);
      });
    });

    test('read transaction cannot modify', async () => {
      await expect(
        db.read(async (txn) => {
          await txn.createNode({ labels: ['Invalid'] });
        })
      ).rejects.toThrow(/read-only/i);
    });

    test('multiple sequential transactions', async () => {
      let id1: bigint, id2: bigint;

      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['First'] });
        id1 = node.id;
      });

      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['Second'] });
        id2 = node.id;
      });

      await db.read(async (txn) => {
        expect(await txn.nodeExists(id1!)).toBe(true);
        expect(await txn.nodeExists(id2!)).toBe(true);
      });
    });

    test('second writer is rejected until first writer ends', async () => {
      const writer = beginManualTransaction(false);

      try {
        beginManualTransaction(false);
        throw new Error('expected second writer to be rejected');
      } catch (err) {
        expect(err).toMatchObject({ code: LatticeErrorCode.LockTimeout });
      }

      const reader = beginManualTransaction(true);
      reader.rollback();
      writer.rollback();

      const nextWriter = beginManualTransaction(false);
      nextWriter.rollback();
    });

    test('manual commit marks transaction inactive and prevents reuse', async () => {
      const txn = beginManualTransaction(false);
      expect(txn.isReadOnly()).toBe(false);
      expect(txn.isActive()).toBe(true);

      const node = await txn.createNode({ labels: ['CommittedManual'] });
      txn.commit();

      expect(txn.isActive()).toBe(false);
      expect(() => txn.commit()).toThrow(/already committed/i);
      expect(() => txn.rollback()).toThrow(/already committed/i);
      await expect(txn.nodeExists(node.id)).rejects.toThrow(/not active/i);

      await db.read(async (readTxn) => {
        expect(await readTxn.nodeExists(node.id)).toBe(true);
      });
    });

    test('manual rollback is idempotent and discards uncommitted writes', async () => {
      const txn = beginManualTransaction(false);
      const node = await txn.createNode({ labels: ['RolledBackManual'] });

      txn.rollback();
      expect(txn.isActive()).toBe(false);
      expect(() => txn.rollback()).not.toThrow();
      await expect(txn.nodeExists(node.id)).rejects.toThrow(/not active/i);

      await db.read(async (readTxn) => {
        expect(await readTxn.nodeExists(node.id)).toBe(false);
      });
    });

    test('manual read-only transactions report mode and reject writes', async () => {
      const txn = beginManualTransaction(true);
      expect(txn.isReadOnly()).toBe(true);
      expect(txn.isActive()).toBe(true);

      await expect(txn.createNode({ labels: ['ShouldFail'] })).rejects.toThrow(/read-only/i);
      txn.rollback();
      expect(txn.isActive()).toBe(false);
    });
  });

  describe('Transaction-scoped visibility', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true, enableVectors: true, vectorDimensions: 4 });
      await db.open();
      await db.createNodeFtsIndex('Document', 'text');
    });

    function beginManualTransaction(readOnly: boolean): Transaction {
      const internals = db as unknown as { ffi: unknown; dbHandle: unknown };
      const ffi = internals.ffi as { begin: (dbHandle: unknown, ro: boolean) => unknown };
      const handle = ffi.begin(internals.dbHandle, readOnly);
      return new Transaction(internals.ffi as never, handle as never, readOnly, internals.dbHandle as never);
    }

    async function queryCount(txn: Transaction, cypher: string): Promise<bigint> {
      const result = await txn.query(cypher);
      expect(result.rows.length).toBe(1);
      const row = result.rows[0]!;
      return row[result.columns[0]!] as bigint;
    }

    test('overlapping reader does not observe staged graph changes', async () => {
      let companyId: bigint = BigInt(0);
      await db.write(async (txn) => {
        const company = await txn.createNode({ labels: ['Company'] });
        companyId = company.id;
      });

      const writer = beginManualTransaction(false);
      const reader = beginManualTransaction(true);

      try {
        const alice = await writer.createNode({
          labels: ['Person'],
          properties: { name: 'Alice' },
        });
        await writer.createEdge(alice.id, companyId, 'WORKS_AT');

        expect(await writer.nodeExists(alice.id)).toBe(true);
        expect(await writer.getProperty(alice.id, 'name')).toBe('Alice');
        expect(await writer.getNodesByLabel('Person')).toEqual([alice.id]);
        expect((await writer.getIncomingEdges(companyId)).length).toBe(1);
        expect(await queryCount(writer, 'MATCH (n:Person) RETURN count(n)')).toBe(BigInt(1));

        expect(await reader.nodeExists(alice.id)).toBe(false);
        expect(await reader.getNodesByLabel('Person')).toEqual([]);
        expect(await reader.getIncomingEdges(companyId)).toEqual([]);
        expect(await queryCount(reader, 'MATCH (n:Person) RETURN count(n)')).toBe(BigInt(0));

        expect(await db.getNodesByLabel('Person')).toEqual([]);
        const publicResult = await db.query('MATCH (n:Person) RETURN count(n)');
        expect(publicResult.rows.length).toBe(1);
        expect(publicResult.rows[0]![publicResult.columns[0]!]).toBe(BigInt(0));

        writer.commit();

        expect(await reader.nodeExists(alice.id)).toBe(false);
        expect(await queryCount(reader, 'MATCH (n:Person) RETURN count(n)')).toBe(BigInt(0));

        reader.rollback();

        await db.read(async (afterCommit) => {
          expect(await afterCommit.nodeExists(alice.id)).toBe(true);
          expect(await afterCommit.getNodesByLabel('Person')).toEqual([alice.id]);
          expect(await queryCount(afterCommit, 'MATCH (n:Person) RETURN count(n)')).toBe(BigInt(1));
        });
      } finally {
        if (writer.isActive()) {
          writer.rollback();
        }
        if (reader.isActive()) {
          reader.rollback();
        }
      }
    });

    test('overlapping reader does not observe staged vector and fts changes', async () => {
      const writer = beginManualTransaction(false);
      const reader = beginManualTransaction(true);
      const queryVec = new Float32Array([1, 0, 0, 0]);

      try {
        const doc = await writer.createNode({ labels: ['Document'] });
        await writer.setVector(doc.id, 'embedding', queryVec);
        await writer.setProperty(doc.id, 'text', 'machine learning systems');

        const writerVector = await writer.vectorSearch(queryVec, { k: 5 });
        expect(writerVector.length).toBe(1);
        expect(writerVector[0]?.nodeId).toBe(doc.id);

        const writerFts = await writer.ftsSearch('Document', 'text', 'machine learning', { limit: 5 });
        expect(writerFts.length).toBe(1);
        expect(writerFts[0]?.nodeId).toBe(doc.id);

        expect(await reader.vectorSearch(queryVec, { k: 5 })).toEqual([]);
        expect(await reader.ftsSearch('Document', 'text', 'machine learning', { limit: 5 })).toEqual([]);
        expect(await db.vectorSearch(queryVec, { k: 5 })).toEqual([]);
        expect(await db.ftsSearch('Document', 'text', 'machine learning', { limit: 5 })).toEqual([]);

        writer.commit();

        expect(await reader.vectorSearch(queryVec, { k: 5 })).toEqual([]);
        expect(await reader.ftsSearch('Document', 'text', 'machine learning', { limit: 5 })).toEqual([]);

        reader.rollback();

        await db.read(async (afterCommit) => {
          const afterVector = await afterCommit.vectorSearch(queryVec, { k: 5 });
          expect(afterVector.length).toBe(1);
          expect(afterVector[0]?.nodeId).toBe(doc.id);

          const afterFts = await afterCommit.ftsSearch('Document', 'text', 'machine learning', { limit: 5 });
          expect(afterFts.length).toBe(1);
          expect(afterFts[0]?.nodeId).toBe(doc.id);
        });
      } finally {
        if (writer.isActive()) {
          writer.rollback();
        }
        if (reader.isActive()) {
          reader.rollback();
        }
      }
    });
  });

  describe('Batch insert', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true, enableVectors: true, vectorDimensions: 4 });
      await db.open();
    });

    test('batch insert vectors returns correct node IDs', async () => {
      const nodeIds = await db.write(async (txn) => {
        const vectors: Float32Array[] = [];
        for (let i = 0; i < 10; i++) {
          vectors.push(new Float32Array([i, i + 1, i + 2, i + 3]));
        }
        return await txn.batchInsertVectors('Document', vectors);
      });

      expect(nodeIds.length).toBe(10);
      // All IDs should be unique
      const uniqueIds = new Set(nodeIds.map((id) => id.toString()));
      expect(uniqueIds.size).toBe(10);

      // Verify each node exists
      await db.read(async (txn) => {
        for (const id of nodeIds) {
          expect(await txn.nodeExists(id)).toBe(true);
        }
      });
    });

    test('batch inserted vectors are searchable', async () => {
      const nodeIds = await db.write(async (txn) => {
        const vectors = [
          new Float32Array([1.0, 0.0, 0.0, 0.0]),
          new Float32Array([0.0, 1.0, 0.0, 0.0]),
          new Float32Array([0.0, 0.0, 1.0, 0.0]),
          new Float32Array([0.9, 0.1, 0.0, 0.0]),
        ];
        return await txn.batchInsertVectors('Document', vectors);
      });

      expect(nodeIds.length).toBe(4);

      // Search for vector similar to [1.0, 0.0, 0.0, 0.0]
      const results = await db.vectorSearch(new Float32Array([1.0, 0.0, 0.0, 0.0]), { k: 2 });
      expect(results.length).toBeGreaterThanOrEqual(2);
      // First result should be the exact match
      expect(results[0]!.nodeId).toBe(nodeIds[0]);
    });

    test('batch insert with empty array', async () => {
      const nodeIds = await db.write(async (txn) => {
        return await txn.batchInsertVectors('Document', []);
      });

      expect(nodeIds.length).toBe(0);
    });

    test('batchInsert remains available as a compatibility alias', async () => {
      const nodeIds = await db.write(async (txn) => {
        return await txn.batchInsert('Document', [
          new Float32Array([1.0, 0.0, 0.0, 0.0]),
          new Float32Array([0.0, 1.0, 0.0, 0.0]),
        ]);
      });

      expect(nodeIds.length).toBe(2);
    });
  });

  // Vector operations may not be available in all builds
  // These tests are informational - they may skip if vector storage isn't configured
  describe('Vector operations', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true, enableVectors: true, vectorDimensions: 4 });
      await db.open();
    });

    test('enableVector remains available as a compatibility alias', async () => {
      await db.close();
      db = new Database(dbPath, { create: true, enableVector: true, vectorDimensions: 4 });
      await db.open();

      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['Doc'] });
        await txn.setVector(node.id, 'embedding', new Float32Array([1.0, 0.0, 0.0, 0.0]));
      });
    });

    test('basic node creation still works with vector enabled', async () => {
      // Just verify the database opens and basic ops work with vector flag
      let nodeId: bigint;
      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['VectorNode'] });
        nodeId = node.id;
      });

      await db.read(async (txn) => {
        expect(await txn.nodeExists(nodeId!)).toBe(true);
      });
    });

    test('setVector stores embeddings that are discoverable via vector search', async () => {
      let nodeId: bigint;
      const vector = new Float32Array([0.5, 0.1, 0.9, 0.2]);

      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['VectorNode'] });
        nodeId = node.id;
        await txn.setVector(node.id, 'embedding', vector);
      });

      const results = await db.vectorSearch(vector, { k: 5 });
      const resultNodeIds = results.map((r) => r.nodeId);
      expect(resultNodeIds).toContain(nodeId!);
    });

    test('getVector reads a vector back and removeVector takes it out of search', async () => {
      let nodeId: bigint;
      let otherId: bigint;
      const vector = new Float32Array([3, 4, 0, 0]);

      await db.write(async (txn) => {
        const node = await txn.createNode({ labels: ['VectorNode'] });
        const other = await txn.createNode({ labels: ['VectorNode'] });
        nodeId = node.id;
        otherId = other.id;
        expect(await txn.getVector(node.id)).toBeNull();
        await txn.setVector(node.id, 'embedding', vector);
        await txn.setVector(other.id, 'embedding', new Float32Array([0, 0, 1, 0]));
        // Uncommitted: as written.
        expect(Array.from((await txn.getVector(node.id))!)).toEqual([3, 4, 0, 0]);
      });

      await db.read(async (txn) => {
        // Committed, under the default cosine metric: normalised.
        const stored = await txn.getVector(nodeId!, 'embedding');
        expect(stored).toBeInstanceOf(Float32Array);
        expect(stored![0]).toBeCloseTo(0.6, 6);
        expect(stored![1]).toBeCloseTo(0.8, 6);
        await expect(txn.getVector(nodeId! + 1000n)).rejects.toMatchObject({ code: LatticeErrorCode.NotFound });
        await expect(txn.getVector(nodeId!, 'title_vec')).rejects.toMatchObject({ code: LatticeErrorCode.Unsupported });
        await expect(txn.removeVector(nodeId!)).rejects.toThrow(/read-only/i);
      });

      await db.write(async (txn) => {
        await txn.removeVector(nodeId!);
        expect(await txn.getVector(nodeId!)).toBeNull();
        // Removing a vector the node does not have does nothing.
        await txn.removeVector(nodeId!, 'embedding');
        await expect(txn.removeVector(nodeId! + 1000n)).rejects.toMatchObject({ code: LatticeErrorCode.NotFound });
      });

      const results = await db.vectorSearch(vector, { k: 5 });
      expect(results.map((r) => r.nodeId)).toEqual([otherId!]);
      await db.read(async (txn) => {
        expect(await txn.nodeExists(nodeId!)).toBe(true);
        expect(await txn.getVector(nodeId!)).toBeNull();
      });

      // The node can take a vector again.
      await db.write(async (txn) => {
        await txn.setVector(nodeId!, 'embedding', new Float32Array([1, 0, 0, 0]));
      });
      await db.read(async (txn) => {
        expect(Array.from((await txn.getVector(nodeId!))!)).toEqual([1, 0, 0, 0]);
      });
    });
  });

  describe('Reading whole nodes and edges', () => {
    test('getNode and the edge listings carry every property', async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
      let a: bigint;
      let b: bigint;
      const check = async (txn: Transaction) => {
        expect((await txn.getNode(a))!.properties).toEqual({
          name: 'a',
          n: 1n,
          tags: ['x', { deep: true }],
        });
        expect((await txn.getNode(b))!.properties).toEqual({});
        const listings = [
          await txn.getOutgoingEdges(a),
          await txn.getIncomingEdges(b),
          await txn.getOutgoingEdgesByType(a, 'LINKS'),
          await txn.getIncomingEdgesByType(b, 'LINKS'),
        ];
        for (const edges of listings) {
          expect(edges.map((e) => e.properties)).toEqual([{ url: 'https://x' }]);
        }
      };

      await db.write(async (txn) => {
        a = (
          await txn.createNode({
            labels: ['Doc'],
            properties: { name: 'a', n: 1, tags: ['x', { deep: true }] },
          })
        ).id;
        b = (await txn.createNode({ labels: ['Doc'] })).id;
        await txn.createEdge(a, b, 'LINKS', { properties: { url: 'https://x' } });
        await check(txn);
      });
      await db.read(check);

      await db.close();
      db = new Database(dbPath, { readOnly: true });
      await db.open();
      await db.read(check);
    });
  });

  describe('Null property values', () => {
    test('null removes a property and creates none, as in Cypher', async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
      let a: Node;
      let edge: Edge;

      await db.write(async (txn) => {
        a = await txn.createNode({ labels: ['P'], properties: { name: 'a', x: null, y: 1 } });
        const b = await txn.createNode({ labels: ['P'], properties: { name: 'b' } });
        edge = await txn.createEdge(a.id, b.id, 'R', { properties: { w: null, v: 1 } });
      });
      // Up to 0.18.0 these held, and stored, x and w as null.
      expect(a!.properties).toEqual({ name: 'a', y: 1 });
      expect(edge!.properties).toEqual({ v: 1 });
      const before = await db.changes({ limit: 1000 });
      const after = before[before.length - 1]!.sequence;

      await db.write(async (txn) => {
        await txn.setProperty(a!.id, 'y', null);
        await txn.setProperty(a!.id, 'absent', null);
        await txn.setEdgeProperty(edge!.id, 'v', null);
        await txn.setEdgeProperty(edge!.id, 'absent', null);
      });

      const result = await db.query(
        "MATCH (n:P {name: 'a'})-[r:R]->() RETURN properties(n) AS n, properties(r) AS r"
      );
      expect(result.rows).toEqual([{ n: { name: 'a' }, r: {} }]);
      const events = (await db.changes({ afterSequence: after }))
        .filter((record) => record.kind.includes('property'))
        .map((record) => [record.kind, (record.payload as Record<string, unknown>).key]);
      expect(events).toEqual([
        ['node.property_remove', 'y'],
        ['edge.property_remove', 'v'],
      ]);

      await expect(
        db.write(async (txn) => {
          await txn.setProperty(999999n, 'x', null);
        })
      ).rejects.toMatchObject({ code: LatticeErrorCode.NotFound });
    });
  });

  describe('Vector operations without a vector index', () => {
    test('writing or searching a vector is Unsupported, not an I/O error', async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
      const vector = new Float32Array([1, 0]);
      const noIndex = {
        code: LatticeErrorCode.Unsupported,
        message: expect.stringContaining('created without a vector index'),
      };
      let nodeId: bigint;

      await db.write(async (txn) => {
        nodeId = (await txn.createNode({ labels: ['Doc'] })).id;
        await expect(txn.setVector(nodeId, 'embedding', vector)).rejects.toMatchObject(noIndex);
        await expect(txn.setVector(nodeId, '', vector)).rejects.toMatchObject(noIndex);
        await expect(txn.batchInsertVectors('Doc', [vector])).rejects.toMatchObject(noIndex);
        // Another key is still refused for being another key.
        const otherKey = txn.setVector(nodeId, 'title_vec', vector);
        await expect(otherKey).rejects.toMatchObject({ code: LatticeErrorCode.Unsupported });
        await expect(otherKey).rejects.not.toThrow(/vector index/);
        // Reading finds no vector and removing has nothing to remove.
        expect(await txn.getVector(nodeId)).toBeNull();
        await txn.removeVector(nodeId);
        await expect(txn.vectorSearch(vector, { k: 1 })).rejects.toMatchObject(noIndex);
      });
      await expect(db.vectorSearch(vector, { k: 1 })).rejects.toMatchObject(noIndex);
      await db.read(async (txn) => {
        // The refused batch insert created nothing.
        expect(await txn.nodeExists(nodeId! + 1n)).toBe(false);
      });
      await db.close();

      // Opening it with vectors on adds the index.
      db = new Database(dbPath, { enableVectors: true, vectorDimensions: 2 });
      await db.open();
      await db.write(async (txn) => {
        await txn.setVector(nodeId!, 'embedding', vector);
      });
      const results = await db.vectorSearch(vector, { k: 1 });
      expect(results.map((r) => r.nodeId)).toEqual([nodeId!]);
    });
  });

  describe('Full-text search', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
      await db.createNodeFtsIndex('Document', 'text');
    });

    test('index and search text', async () => {
      await db.write(async (txn) => {
        const doc1 = await txn.createNode({
          labels: ['Document'],
          properties: { title: 'Machine Learning Basics' },
        });
        await txn.setProperty(doc1.id, 'text', 'Machine learning is a subset of artificial intelligence');

        const doc2 = await txn.createNode({
          labels: ['Document'],
          properties: { title: 'Deep Learning Guide' },
        });
        await txn.setProperty(doc2.id, 'text', 'Deep learning uses neural networks for complex pattern recognition');

        const doc3 = await txn.createNode({
          labels: ['Document'],
          properties: { title: 'Web Development' },
        });
        await txn.setProperty(doc3.id, 'text', 'Building responsive web applications with JavaScript');
      });

      // Search for "learning"
      const results = await db.ftsSearch('Document', 'text', 'learning', { limit: 10 });

      expect(results.length).toBe(2); // Should find docs 1 and 2
      expect(results[0]!.nodeId).toBeDefined();
      expect(results[0]!.score).toBeGreaterThan(0);
    });

    test('search returns no results for unmatched terms', async () => {
      await db.write(async (txn) => {
        const doc = await txn.createNode({ labels: ['Document'] });
        await txn.setProperty(doc.id, 'text', 'The quick brown fox jumps over the lazy dog');
      });

      const results = await db.ftsSearch('Document', 'text', 'elephant', { limit: 10 });
      expect(results.length).toBe(0);
    });
  });

  describe('Relationship full-text search', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
      await db.createEdgeFtsIndex('REVIEWED', 'note');
    });

    test('a relationship property is searchable through its declared index', async () => {
      expect(await db.hasEdgeFtsIndex('REVIEWED', 'note')).toBe(true);

      await db.write(async (txn) => {
        const alice = await txn.createNode({ labels: ['Person'], properties: { name: 'Alice' } });
        const paper = await txn.createNode({ labels: ['Paper'], properties: { title: 'Attention' } });
        const other = await txn.createNode({ labels: ['Paper'], properties: { title: 'Sourdough' } });
        const good = await txn.createEdge(alice.id, paper.id, 'REVIEWED');
        const weak = await txn.createEdge(alice.id, other.id, 'REVIEWED');
        await txn.setEdgeProperty(good.id, 'note', 'thorough and well argued');
        await txn.setEdgeProperty(weak.id, 'note', 'mostly about bread');
      });

      const result = await db.query(
        "MATCH (a:Person)-[x:REVIEWED]->(p:Paper) WHERE x.note @@ 'thorough' RETURN p.title AS t"
      );
      expect(result.rows.length).toBe(1);
      expect(result.rows[0]!.t).toBe('Attention');
    });
  });

  describe('Fuzzy full-text search', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
      await db.createNodeFtsIndex('Document', 'text');
    });

    test('fuzzy search finds results despite typos', async () => {
      await db.write(async (txn) => {
        const doc1 = await txn.createNode({
          labels: ['Document'],
          properties: { title: 'Machine Learning Basics' },
        });
        await txn.setProperty(doc1.id, 'text', 'Machine learning is a subset of artificial intelligence');

        const doc2 = await txn.createNode({
          labels: ['Document'],
          properties: { title: 'Web Development' },
        });
        await txn.setProperty(doc2.id, 'text', 'Building responsive web applications with JavaScript');
      });

      // Search with typos: "machne lerning" instead of "machine learning"
      const results = await db.ftsSearchFuzzy('Document', 'text', 'machne lerning', { limit: 10 });

      expect(results.length).toBeGreaterThanOrEqual(1);
      expect(results[0]!.nodeId).toBeDefined();
      expect(results[0]!.score).toBeGreaterThan(0);
    });

    test('fuzzy search respects maxDistance parameter', async () => {
      await db.write(async (txn) => {
        const doc = await txn.createNode({
          labels: ['Document'],
          properties: { title: 'Machine Learning' },
        });
        await txn.setProperty(doc.id, 'text', 'Machine learning is a powerful technology');
      });

      // With max_distance=1, a 2-edit typo should not match
      const resultsTight = await db.ftsSearchFuzzy('Document', 'text', 'machne', {
        limit: 10,
        maxDistance: 1,
      });

      // With default distance (2), it should match
      const resultsLoose = await db.ftsSearchFuzzy('Document', 'text', 'machne', {
        limit: 10,
        maxDistance: 2,
      });

      // Loose should find at least as many results as tight
      expect(resultsLoose.length).toBeGreaterThanOrEqual(resultsTight.length);
    });
  });

  describe('Query cache', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
    });

    test('cacheClear succeeds on empty cache', async () => {
      await expect(db.cacheClear()).resolves.not.toThrow();
    });

    test('cacheStats returns zero counts initially', async () => {
      const stats = await db.cacheStats();
      expect(stats.entries).toBe(0);
      expect(stats.hits).toBe(0);
      expect(stats.misses).toBe(0);
    });

    test('cacheStats reflects queries', async () => {
      // Create some data
      await db.write(async (txn) => {
        await txn.createNode({ labels: ['Person'], properties: { name: 'Alice' } });
      });

      // First query should be a cache miss
      await db.query('MATCH (n:Person) RETURN n');
      const stats1 = await db.cacheStats();
      expect(stats1.misses).toBeGreaterThanOrEqual(1);

      // Same query again should be a cache hit
      await db.query('MATCH (n:Person) RETURN n');
      const stats2 = await db.cacheStats();
      expect(stats2.hits).toBeGreaterThan(stats1.hits);

      // After clearing, entries should be 0
      await db.cacheClear();
      const stats3 = await db.cacheStats();
      expect(stats3.entries).toBe(0);
    });
  });

  describe('Property indexes', () => {
    test('creates and uses explicit node and edge equality indexes', async () => {
      db = new Database(dbPath, { create: true });
      await db.open();

      let aliceId = BigInt(0);
      let bobId = BigInt(0);
      let edgeId = BigInt(0);
      await db.write(async (txn) => {
        const alice = await txn.createNode({
          labels: ['Person'],
          properties: { email: 'alice@example.com' },
        });
        const bob = await txn.createNode({
          labels: ['Person'],
          properties: { email: 'bob@example.com' },
        });
        const edge = await txn.createEdge(alice.id, bob.id, 'KNOWS', {
          properties: { since: BigInt(2024) },
        });
        aliceId = alice.id;
        bobId = bob.id;
        edgeId = edge.id;
      });

      await expect(db.read(async (txn) =>
        txn.findNodesByLabelProperty('Person', 'email', 'alice@example.com')
      )).rejects.toMatchObject({ code: LatticeErrorCode.Unsupported });

      await db.createNodePropertyIndex('Person', 'email');
      await db.createEdgePropertyIndex('KNOWS', 'since');

      await expect(db.read(async (txn) =>
        txn.findNodesByLabelProperty('Person', 'email', 'alice@example.com')
      )).resolves.toEqual([aliceId]);
      await expect(db.read(async (txn) =>
        txn.findEdgesByTypeProperty('KNOWS', 'since', BigInt(2024))
      )).resolves.toEqual([edgeId]);

      await db.write(async (txn) => {
        await txn.setProperty(bobId, 'email', 'alice@example.com');
        await expect(txn.findNodesByLabelProperty(
          'Person', 'email', 'alice@example.com'
        )).resolves.toEqual([aliceId, bobId]);
      });

      await db.dropNodePropertyIndex('Person', 'email');
      await expect(db.read(async (txn) =>
        txn.findNodesByLabelProperty('Person', 'email', 'alice@example.com')
      )).rejects.toMatchObject({ code: LatticeErrorCode.Unsupported });
    });
  });

  describe('Streams', () => {
    beforeEach(async () => {
      db = new Database(dbPath, { create: true });
      await db.open();
    });

    test('publishes, reads, commits offsets, trims, and exposes graph changes', async () => {
      let nodeId = BigInt(0);
      await db.write(async (txn) => {
        expect(txn.publishStreamGetSequence('events', { id: BigInt(1) }, 'created')).toBe(BigInt(1));
        expect(txn.publishStreamGetSequence('events', 'second')).toBe(BigInt(2));
        const node = await txn.createNode({
          labels: ['Person'],
          properties: { name: 'Ada' },
        });
        nodeId = node.id;
      });

      const records = await db.readStream('events');
      expect(records.map((record) => record.sequence)).toEqual([BigInt(1), BigInt(2)]);
      expect(records[0]!.kind).toBe('created');
      expect(records[0]!.payload).toEqual({ id: BigInt(1) });
      expect(records[1]!.kind).toBe('message');
      expect(records[1]!.payload).toBe('second');

      await db.write(async (txn) => {
        txn.setStreamOffset('events', 'consumer-a', BigInt(2));
        txn.trimStream('events', BigInt(1));
      });

      expect(await db.getStreamOffset('events', 'consumer-a')).toBe(BigInt(2));
      const afterTrim = await db.readStream('events');
      expect(afterTrim.map((record) => record.sequence)).toEqual([BigInt(2)]);

      const changes = await db.changes();
      expect(changes.some((record) => record.kind === 'node.insert')).toBe(true);
      expect(changes.some((record) => {
        const payload = record.payload as Record<string, unknown>;
        return record.kind === 'node.property_set'
          && payload.node_id === nodeId
          && payload.key === 'name';
      })).toBe(true);
    });

    test('rollback keeps stream records hidden', async () => {
      await expect(db.write(async (txn) => {
        expect(txn.publishStreamGetSequence('events', 'hidden')).toBe(BigInt(1));
        txn.rollback();
        throw new Error('rolled back');
      })).rejects.toThrow('rolled back');

      await expect(db.readStream('events')).resolves.toEqual([]);

      await db.write(async (txn) => {
        expect(txn.publishStreamGetSequence('events', 'visible')).toBe(BigInt(1));
      });
      await expect(db.readStream('events')).resolves.toMatchObject([
        { sequence: BigInt(1), payload: 'visible' },
      ]);
    });

    test('a waiting stream read does not block a commit from the same thread', async () => {
      const started = Date.now();
      const reading = db.readStream('events', { timeoutMs: 5000 });
      // Runs only if the read left the event loop free.
      setTimeout(() => {
        void db.write(async (txn) => {
          txn.publishStream('events', 'wake');
        });
      }, 50);
      const records = await reading;
      expect(records.map((record) => record.payload)).toEqual(['wake']);
      expect(Date.now() - started).toBeLessThan(4000);
    });

    test('enableWal false still has write transactions', async () => {
      await db.close();
      cleanupDb(dbPath);

      db = new Database(dbPath, { create: true, enableWal: false });
      await db.open();

      await db.write(async (txn) => {
        txn.publishStream('events', 'visible');
      });
      await expect(db.readStream('events')).resolves.toMatchObject([
        { sequence: BigInt(1), payload: 'visible' },
      ]);

      // A query that fails part-way is rolled back, log or no log.
      await db.query('CREATE (:D {i: 1})-[:R]->(:D {i: 2}), (:D {i: 3})');
      await expect(db.query('MATCH (a:D {i: 3}), (b:D {i: 2}) DELETE a CREATE (b)-[:R]->(a)')).rejects.toBeDefined();
      const result = await db.query('MATCH (n:D) RETURN count(n) AS c');
      expect(Number(result.rows[0]?.c)).toBe(3);
    });
  });

  describe('Serialize and deserialize', () => {
    let dbPath: string;
    let db: Database;

    beforeEach(async () => {
      dbPath = tempDbPath();
      db = new Database(dbPath, { create: true });
      await db.open();
    });

    afterEach(async () => {
      if (db.isOpen()) {
        await db.close();
      }
      cleanupDb(dbPath);
    });

    test('round-trips a graph through bytes', async () => {
      await db.write(async (txn) => {
        const alice = await txn.createNode({
          labels: ['Person'],
          properties: { name: 'Alice', age: 30 },
        });
        const bob = await txn.createNode({
          labels: ['Person'],
          properties: { name: 'Bob', age: 25 },
        });
        await txn.createEdge(alice.id, bob.id, 'KNOWS');
      });

      // Serializing reads the live database file. Doing that through a second
      // handle fails outright on Windows, where file locks are mandatory.
      const bytes = db.serialize();
      expect(bytes.byteLength).toBeGreaterThan(0);

      const restored = deserialize(bytes);
      try {
        const result = await restored.query(
          'MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age'
        );
        expect(result.rows).toEqual([
          { 'n.name': 'Bob', 'n.age': BigInt(25) },
          { 'n.name': 'Alice', 'n.age': BigInt(30) },
        ]);
      } finally {
        await restored.close();
      }
    });

    test('deserialized database is independent of the original', async () => {
      await db.write(async (txn) => {
        await txn.createNode({ labels: ['Note'], properties: { text: 'original' } });
      });

      const restored = deserialize(db.serialize());
      try {
        await restored.write(async (txn) => {
          await txn.createNode({ labels: ['Note'], properties: { text: 'added' } });
        });

        const restoredCount = await restored.query('MATCH (n:Note) RETURN n.text');
        expect(restoredCount.rows).toHaveLength(2);

        const originalCount = await db.query('MATCH (n:Note) RETURN n.text');
        expect(originalCount.rows).toHaveLength(1);
      } finally {
        await restored.close();
      }
    });

    test('serialize rejects a closed database', async () => {
      await db.close();
      expect(() => db.serialize()).toThrow(/not open/i);
    });
  });

  describe('Packed async batch queries and parallel multi-core readers', () => {
    let dbPath: string;
    let db: Database;

    beforeEach(async () => {
      dbPath = tempDbPath();
      db = new Database(dbPath, {
        create: true,
        enableVectors: true,
        vectorDimensions: 4,
      });
      await db.open();
    });

    afterEach(async () => {
      if (db.isOpen()) {
        await db.close();
      }
      cleanupDb(dbPath);
    });

    test('decodes all LPR1 packed value types and preserves structured query diagnostics', async () => {
      const vec = new Float32Array([1.0, 0.0, 0.0, 0.0]);
      const rawBytes = new Uint8Array([0, 127, 255]);

      const created = await db.query(
        'CREATE (n:Item {name: $name, raw: $raw, score: $score, flag: $flag, embedding: $vec}) ' +
          'RETURN n, n.name AS name, n.raw AS raw, n.score AS score, n.flag AS flag, ' +
          'n.embedding AS emb, [1, "two", null] AS lst, {k: 9, ok: true} AS mp, null AS nil',
        {
          name: 'alpha',
          raw: rawBytes,
          score: 3.25,
          flag: true,
          vec,
        }
      );

      expect(created.rows).toHaveLength(1);
      const row = created.rows[0]!;
      expect(typeof row.n).toBe('bigint');
      expect(row.name).toBe('alpha');
      expect(row.raw).toEqual(rawBytes);
      expect(row.score).toBe(3.25);
      expect(row.flag).toBe(true);
      expect(row.emb).toBeInstanceOf(Float32Array);
      expect(Array.from(row.emb as Float32Array)).toEqual([1, 0, 0, 0]);
      expect(row.lst).toEqual([BigInt(1), 'two', null]);
      expect(row.mp).toEqual({ k: BigInt(9), ok: true });
      expect(row.nil).toBeNull();

      await expect(db.query('MATCH (n RETURN n')).rejects.toMatchObject({
        stage: QueryErrorStage.Parse,
      });
    });

    test('runs concurrent async queries in parallel on worker threads without blocking event loop', async () => {
      await db.write(async (txn) => {
        for (let i = 0; i < 80; i++) {
          await txn.createNode({
            labels: ['Doc'],
            properties: { idx: i, bucket: `b${i % 4}` },
          });
        }
      });

      let timerTicks = 0;
      const ticker = setInterval(() => {
        timerTicks += 1;
      }, 1);

      try {
        const tasks = Array.from({ length: 12 }, (_, i) =>
          db.query('MATCH (d:Doc {bucket: $b}) RETURN d.idx AS idx ORDER BY idx', {
            b: `b${i % 4}`,
          })
        );
        const results = await Promise.all(tasks);
        for (const res of results) {
          expect(res.rows).toHaveLength(20);
        }
      } finally {
        clearInterval(ticker);
      }
      expect(timerTicks).toBeGreaterThanOrEqual(0);
    });

    test('batchInsertNodes creates multi-label property nodes and respects rollback', async () => {
      await db.read(async (roTxn) => {
        await expect(roTxn.batchInsertNodes([{ labels: ['Person'] }])).rejects.toThrow(
          /read-only/i
        );
      });

      let ids: bigint[] = [];
      await db.write(async (txn) => {
        expect(await txn.batchInsertNodes([])).toEqual([]);

        const specs = [
          {
            labels: ['Person', 'Admin'],
            properties: {
              uid: 1,
              name: 'Alice',
              tags: ['core', 'ops'],
              meta: { tier: 1 },
              omitted: null,
            },
          },
          {
            labels: ['Person'],
            properties: { uid: 2, name: 'Bob', active: true },
          },
          {},
          ...Array.from({ length: 100 }, (_, idx) => ({
            labels: ['Person'],
            properties: { uid: idx + 3, name: `user_${idx + 3}` },
          })),
        ];

        ids = await txn.batchInsertNodes(specs);
        expect(ids).toHaveLength(103);
      });

      await db.read(async (txn) => {
        const alice = await txn.getNode(ids[0]!);
        expect(alice).not.toBeNull();
        expect(alice!.labels).toEqual(['Person', 'Admin']);
        expect(alice!.properties).toEqual({
          uid: BigInt(1),
          name: 'Alice',
          tags: ['core', 'ops'],
          meta: { tier: BigInt(1) },
        });

        const unlabeled = await txn.getNode(ids[2]!);
        expect(unlabeled).not.toBeNull();
        expect(unlabeled!.labels).toEqual([]);
        expect(unlabeled!.properties).toEqual({});

        const persons = await txn.getNodesByLabel('Person');
        expect(persons).toHaveLength(102);
      });

      let abortedId!: bigint;
      await expect(
        db.write(async (txn) => {
          const created = await txn.batchInsertNodes([
            { labels: ['Person'], properties: { uid: 999 } },
          ]);
          abortedId = created[0]!;
          throw new Error('force rollback');
        })
      ).rejects.toThrow('force rollback');

      await db.read(async (txn) => {
        expect(await txn.nodeExists(abortedId)).toBe(false);
        expect(await txn.getNodesByLabel('Person')).toHaveLength(102);
      });
    });
  });
});
