import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Database, isLibraryAvailable } from '../src';

const describeIfLib = isLibraryAvailable() ? describe : describe.skip;

describeIfLib('Observability metrics and Copy-on-Write fork diff/merge', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-obs-merge-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('captures metrics, histograms, Prometheus text, slow queries, and Cypher CALL db.metrics()', async () => {
    const db = new Database(path.join(tmpDir, 'metrics.ltdb'), { create: true });
    await db.open();
    try {
      await db.setSlowQueryThresholdUs(0);
      await db.query("CREATE (:Agent {name: 'Atlas', role: 'planner'})");
      const res = await db.query('MATCH (a:Agent) RETURN a.name AS name');
      expect(res.rows.length).toBe(1);
      expect(res.rows[0]?.name).toBe('Atlas');

      const snap = await db.metrics();
      expect(snap.graph.nodes).toBe(1);
      expect(snap.queries.total).toBeGreaterThanOrEqual(2);
      expect(snap.latencies.query.count).toBeGreaterThanOrEqual(2);
      expect(snap.slow_queries.length).toBeGreaterThanOrEqual(2);

      const prom = await db.metricsPrometheus();
      expect(prom).toContain('lattice_graph_nodes 1');
      expect(prom).toContain('lattice_queries_total');
      expect(prom).toContain('lattice_query_duration_seconds_bucket');

      const proc = await db.query(
        'CALL db.metrics() YIELD name, category, value RETURN name, category, value'
      );
      expect(
        proc.rows.some((r) => r.name === 'nodes' && r.category === 'graph' && Number(r.value) === 1)
      ).toBe(true);

      await db.clearSlowQueries();
      expect((await db.metrics()).slow_queries.length).toBe(0);

      await db.resetMetrics();
      const after = await db.metrics();
      expect(after.graph.nodes).toBe(1);
      expect(after.queries.total).toBe(0);
    } finally {
      await db.close();
    }
  });

  it('diffs and merges a Copy-on-Write fork even when parent allocates concurrent IDs', async () => {
    const db = new Database(path.join(tmpDir, 'merge.ltdb'), { create: true });
    await db.open();
    try {
      await db.query(
        "CREATE (a:Topic {name: 'GraphRAG', score: 1})-[:RELATES {weight: 1}]->(b:Topic {name: 'PPR', score: 2})"
      );

      const fork = await db.fork();
      try {
        expect((await fork.diff(db)).is_empty).toBe(true);

        // Concurrent parent write allocates overlapping sequential IDs
        await db.query("CREATE (:Topic {name: 'MainOnly', score: 10})");

        // Sandbox mutations on fork
        await fork.query("MATCH (t:Topic {name: 'GraphRAG'}) SET t.score = 99");
        await fork.query(
          "MATCH (p:Topic {name: 'PPR'}) CREATE (p)-[:RELATES {weight: 5}]->(:Topic {name: 'Observability', score: 7})"
        );

        const delta = await fork.diff(db);
        expect(delta.is_empty).toBe(false);
        expect(delta.summary.nodes_added).toBe(1);
        expect(delta.summary.nodes_modified).toBe(1);
        expect(delta.summary.edges_added).toBe(1);

        const stats = await db.mergeFork(fork);
        expect(stats.nodesAdded).toBe(1n);
        expect(stats.nodesModified).toBe(1n);
        expect(stats.edgesAdded).toBe(1n);

        const merged = await db.query('MATCH (t:Topic) RETURN t.name AS name, t.score AS score');
        const byName = new Map(merged.rows.map((r) => [String(r.name), Number(r.score)]));
        expect(byName.get('GraphRAG')).toBe(99);
        expect(byName.get('PPR')).toBe(2);
        expect(byName.get('MainOnly')).toBe(10);
        expect(byName.get('Observability')).toBe(7);
      } finally {
        await fork.close();
      }
    } finally {
      await db.close();
    }
  });
});
