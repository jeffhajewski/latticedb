package io.latticedb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class ObservabilityAndMergeTest {

    @Test
    void metricsPrometheusSlowQueriesAndCallProcedure(@TempDir Path tempDir) {
        Path dbPath = tempDir.resolve("metrics.ltdb");
        try (Database db = Database.open(dbPath.toString(), OpenOptions.defaults().create(true))) {
            db.setSlowQueryThresholdMicros(0L);
            db.query("CREATE (:Agent {name: 'Atlas', role: 'planner'})");
            QueryResult rows = db.query("MATCH (a:Agent) RETURN a.name AS name");
            assertEquals(1, rows.rows().size());
            assertEquals("Atlas", rows.rows().get(0).get("name"));

            String json = db.metricsJson();
            assertTrue(json.contains("\"nodes\":1"));
            assertTrue(json.contains("\"slow_queries\":[{"));

            String prom = db.metricsPrometheus();
            assertTrue(prom.contains("lattice_graph_nodes 1"));
            assertTrue(prom.contains("lattice_queries_total"));
            assertTrue(prom.contains("lattice_query_duration_seconds_bucket"));

            QueryResult proc = db.query(
                    "CALL db.metrics() YIELD name, category, value RETURN name, category, value");
            assertTrue(proc.rows().stream().anyMatch(
                    r -> "nodes".equals(r.get("name"))
                            && "graph".equals(r.get("category"))
                            && ((Number) r.get("value")).longValue() == 1L));

            db.clearSlowQueries();
            assertTrue(db.metricsJson().contains("\"slow_queries\":[]"));

            db.resetMetrics();
            assertTrue(db.metricsJson().contains("\"total\":0"));
        }
    }

    @Test
    void forkDiffAndMergeWithConcurrentParentWrites(@TempDir Path tempDir) {
        Path dbPath = tempDir.resolve("merge.ltdb");
        try (Database db = Database.open(dbPath.toString(), OpenOptions.defaults().create(true))) {
            db.query("CREATE (a:Topic {name: 'GraphRAG', score: 1})-[:RELATES {weight: 1}]->(b:Topic {name: 'PPR', score: 2})");

            try (Database fork = db.fork()) {
                assertTrue(fork.diffJson(db).contains("\"is_empty\":true"));

                db.query("CREATE (:Topic {name: 'MainOnly', score: 10})");
                fork.query("MATCH (t:Topic {name: 'GraphRAG'}) SET t.score = 99");
                fork.query("MATCH (p:Topic {name: 'PPR'}) CREATE (p)-[:RELATES {weight: 5}]->(:Topic {name: 'Observability', score: 7})");

                String delta = fork.diffJson(db);
                assertTrue(delta.contains("\"is_empty\":false"));
                assertTrue(delta.contains("\"nodes_added\":1"));
                assertTrue(delta.contains("\"nodes_modified\":1"));

                MergeStats stats = db.mergeFork(fork);
                assertEquals(1L, stats.nodesAdded());
                assertEquals(1L, stats.nodesModified());
                assertEquals(1L, stats.edgesAdded());

                QueryResult merged = db.query("MATCH (t:Topic) RETURN count(t) AS c");
                assertEquals(4L, ((Number) merged.rows().get(0).get("c")).longValue());
            }
        }
    }
}
