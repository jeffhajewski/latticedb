package latticedb

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestObservabilityMetricsAndSlowQueries(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "metrics.ltdb")
	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.SetSlowQueryThresholdMicros(0); err != nil {
		t.Fatalf("SetSlowQueryThresholdMicros failed: %v", err)
	}

	if _, err := db.Query("CREATE (:Agent {name: 'Atlas', role: 'planner'})", nil); err != nil {
		t.Fatalf("CREATE query failed: %v", err)
	}
	res, err := db.Query("MATCH (a:Agent) RETURN a.name AS name", nil)
	if err != nil {
		t.Fatalf("MATCH query failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["name"] != "Atlas" {
		t.Fatalf("unexpected rows: %+v", res.Rows)
	}

	snap, err := db.Metrics()
	if err != nil {
		t.Fatalf("Metrics failed: %v", err)
	}
	graphMap := snap["graph"].(map[string]any)
	if int(graphMap["nodes"].(float64)) != 1 {
		t.Fatalf("expected 1 node in metrics, got %+v", graphMap)
	}
	queriesMap := snap["queries"].(map[string]any)
	if int(queriesMap["total"].(float64)) < 2 {
		t.Fatalf("expected >= 2 queries, got %+v", queriesMap)
	}
	slowQueries := snap["slow_queries"].([]any)
	if len(slowQueries) < 2 {
		t.Fatalf("expected >= 2 slow queries, got %d", len(slowQueries))
	}

	prom, err := db.MetricsPrometheus()
	if err != nil {
		t.Fatalf("MetricsPrometheus failed: %v", err)
	}
	for _, needle := range []string{
		"lattice_graph_nodes 1",
		"lattice_queries_total",
		"lattice_query_duration_seconds_bucket",
	} {
		if !strings.Contains(prom, needle) {
			t.Fatalf("expected Prometheus output to contain %q", needle)
		}
	}

	proc, err := db.Query("CALL db.metrics() YIELD name, category, value RETURN name, category, value", nil)
	if err != nil {
		t.Fatalf("CALL db.metrics() failed: %v", err)
	}
	foundGraphNodes := false
	for _, row := range proc.Rows {
		if row["name"] == "nodes" && row["category"] == "graph" && row["value"] == int64(1) {
			foundGraphNodes = true
			break
		}
	}
	if !foundGraphNodes {
		t.Fatalf("CALL db.metrics() did not return graph.nodes == 1")
	}

	if err := db.ClearSlowQueries(); err != nil {
		t.Fatalf("ClearSlowQueries failed: %v", err)
	}
	snapAfterClear, err := db.Metrics()
	if err != nil {
		t.Fatalf("Metrics after clear failed: %v", err)
	}
	if len(snapAfterClear["slow_queries"].([]any)) != 0 {
		t.Fatalf("expected 0 slow queries after ClearSlowQueries")
	}

	if err := db.ResetMetrics(); err != nil {
		t.Fatalf("ResetMetrics failed: %v", err)
	}
	snapAfterReset, err := db.Metrics()
	if err != nil {
		t.Fatalf("Metrics after reset failed: %v", err)
	}
	if int(snapAfterReset["queries"].(map[string]any)["total"].(float64)) != 0 {
		t.Fatalf("expected queries.total == 0 after ResetMetrics")
	}
}

func TestForkDiffAndMerge(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "fork_merge.ltdb")
	db, err := Open(dbPath, OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if _, err := db.Query(
		"CREATE (a:Topic {name: 'GraphRAG', score: 1})-[:RELATES {weight: 1}]->(b:Topic {name: 'PPR', score: 2})",
		nil,
	); err != nil {
		t.Fatalf("seed query failed: %v", err)
	}

	fork, err := db.Fork()
	if err != nil {
		t.Fatalf("Fork failed: %v", err)
	}
	defer fork.Close()

	initialDiff, err := fork.Diff(db)
	if err != nil {
		t.Fatalf("initial Diff failed: %v", err)
	}
	if !initialDiff.IsEmpty {
		t.Fatalf("expected empty diff immediately after Fork")
	}

	// Concurrent parent write allocates overlapping sequential IDs
	if _, err := db.Query("CREATE (:Topic {name: 'MainOnly', score: 10})", nil); err != nil {
		t.Fatalf("parent concurrent write failed: %v", err)
	}

	// Sandbox mutations on fork
	if _, err := fork.Query("MATCH (t:Topic {name: 'GraphRAG'}) SET t.score = 99", nil); err != nil {
		t.Fatalf("fork SET failed: %v", err)
	}
	if _, err := fork.Query(
		"MATCH (p:Topic {name: 'PPR'}) CREATE (p)-[:RELATES {weight: 5}]->(:Topic {name: 'Observability', score: 7})",
		nil,
	); err != nil {
		t.Fatalf("fork CREATE failed: %v", err)
	}

	delta, err := fork.Diff(db)
	if err != nil {
		t.Fatalf("Diff failed: %v", err)
	}
	if delta.IsEmpty || delta.Summary.NodesAdded != 1 || delta.Summary.NodesModified != 1 || delta.Summary.EdgesAdded != 1 {
		t.Fatalf("unexpected diff summary: %+v", delta.Summary)
	}

	stats, err := db.MergeFork(fork)
	if err != nil {
		t.Fatalf("MergeFork failed: %v", err)
	}
	if stats.NodesAdded != 1 || stats.NodesModified != 1 || stats.EdgesAdded != 1 {
		t.Fatalf("unexpected merge stats: %+v", stats)
	}

	merged, err := db.Query("MATCH (t:Topic) RETURN t.name AS name, t.score AS score", nil)
	if err != nil {
		t.Fatalf("post-merge query failed: %v", err)
	}
	got := map[string]int64{}
	for _, row := range merged.Rows {
		got[row["name"].(string)] = row["score"].(int64)
	}
	if len(got) != 4 || got["GraphRAG"] != 99 || got["PPR"] != 2 || got["MainOnly"] != 10 || got["Observability"] != 7 {
		t.Fatalf("unexpected merged topics: %+v", got)
	}
}
