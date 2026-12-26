"""Tests for observability metrics, slow-query flight recorder, Cypher procedures, and fork diff/merge."""

from pathlib import Path

from latticedb import Database, MergeStats


def test_metrics_slow_queries_and_prometheus(tmp_path: Path) -> None:
    db_path = tmp_path / "metrics.ltdb"
    with Database(db_path, create=True) as db:
        db.set_slow_query_threshold_us(0)
        db.query("CREATE (:Agent {name: 'Atlas', role: 'planner'})")
        rows = db.query("MATCH (a:Agent) RETURN a.name AS name").fetchall()
        assert len(rows) == 1
        assert rows[0]["name"] == "Atlas"

        snap = db.metrics()
        assert snap["graph"]["nodes"] == 1
        assert snap["queries"]["total"] >= 2
        assert snap["latencies"]["query"]["count"] >= 2
        assert len(snap["slow_queries"]) >= 2

        prom = db.metrics_prometheus()
        assert "lattice_graph_nodes 1" in prom
        assert "lattice_queries_total" in prom
        assert "lattice_query_duration_seconds_bucket" in prom

        # Cypher CALL db.metrics() procedure
        proc_rows = db.query(
            "CALL db.metrics() YIELD name, category, value RETURN name, category, value"
        ).fetchall()
        assert any(
            r["name"] == "nodes" and r["category"] == "graph" and r["value"] == 1
            for r in proc_rows
        )

        db.clear_slow_queries()
        assert len(db.metrics()["slow_queries"]) == 0

        db.reset_metrics()
        after = db.metrics()
        assert after["graph"]["nodes"] == 1
        assert after["queries"]["total"] == 0


def test_fork_diff_and_merge_with_concurrent_parent_writes(tmp_path: Path) -> None:
    db_path = tmp_path / "fork_merge.ltdb"
    with Database(db_path, create=True) as db:
        db.query(
            "CREATE (a:Topic {name: 'GraphRAG', score: 1})-[:RELATES {weight: 1}]->(b:Topic {name: 'PPR', score: 2})"
        )

        fork = db.fork()
        try:
            assert fork.diff(db)["is_empty"] is True

            # Concurrent parent write allocates overlapping sequential IDs
            db.query("CREATE (:Topic {name: 'MainOnly', score: 10})")

            # Sandbox mutations in fork
            fork.query("MATCH (t:Topic {name: 'GraphRAG'}) SET t.score = 99")
            fork.query(
                "MATCH (p:Topic {name: 'PPR'}) CREATE (p)-[:RELATES {weight: 5}]->(:Topic {name: 'Observability', score: 7})"
            )

            delta = fork.diff(db)
            assert delta["is_empty"] is False
            assert delta["summary"]["nodes_added"] == 1
            assert delta["summary"]["nodes_modified"] == 1
            assert delta["summary"]["edges_added"] == 1

            stats = db.merge_fork(fork)
            assert isinstance(stats, MergeStats)
            assert stats.nodes_added == 1
            assert stats.nodes_modified == 1
            assert stats.edges_added == 1

            topics = {
                r["name"]: r["score"]
                for r in db.query("MATCH (t:Topic) RETURN t.name AS name, t.score AS score")
            }
            assert topics == {
                "GraphRAG": 99,
                "PPR": 2,
                "MainOnly": 10,
                "Observability": 7,
            }
        finally:
            fork.close()
