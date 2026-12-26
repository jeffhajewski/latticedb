"""Tests for recency/importance GraphRAG retrieval, semantic entity resolution, and batch edge insert."""

from __future__ import annotations

from pathlib import Path

import latticedb


def test_resolve_entity_and_batch_insert_edges(tmp_path: Path) -> None:
    db_path = tmp_path / "entities.ltdb"
    with latticedb.Database(db_path, create=True) as db:
        db.create_node_property_index("Entity", "name")
        db.create_node_fts_index("Entity", "name")

        with db.write() as txn:
            pg = txn.resolve_entity("Entity", "PostgreSQL")
            assert pg.created is True
            assert pg.match_kind == "created"

            # Folded punctuation/case match
            folded = txn.resolve_entity("Entity", "Postgre-SQL")
            assert folded.created is False
            assert folded.node_id == pg.node_id
            assert folded.match_kind == "exact"

            # Typo fuzzy match + alias recording
            fuzzy = txn.resolve_entity("Entity", "PostgrSQL")
            assert fuzzy.created is False
            assert fuzzy.node_id == pg.node_id
            assert fuzzy.match_kind == "fuzzy"

            # Subsequent lookup hits recorded alias directly
            alias_hit = txn.resolve_entity("Entity", "PostgrSQL")
            assert alias_hit.node_id == pg.node_id
            assert alias_hit.match_kind == "alias"

            lt = txn.resolve_entity("Entity", "LatticeDB")
            assert lt.created is True

            eids = txn.batch_insert_edges(
                [
                    {
                        "source_id": lt.node_id,
                        "target_id": pg.node_id,
                        "edge_type": "BENCHMARKED_AGAINST",
                        "properties": {"speedup": 3.45, "omitted": None},
                    },
                    {
                        "source": pg.node_id,
                        "target": lt.node_id,
                        "type": "INSPIRES",
                    },
                ]
            )
            assert len(eids) == 2
            txn.commit()

        rows = list(
            db.query(
                "MATCH (a:Entity)-[r:BENCHMARKED_AGAINST]->(b:Entity) "
                "RETURN a.name AS a, b.name AS b, r.speedup AS speedup"
            )
        )
        assert len(rows) == 1
        assert rows[0]["a"] == "LatticeDB"
        assert rows[0]["b"] == "PostgreSQL"
        assert abs(float(rows[0]["speedup"]) - 3.45) < 1e-6


def test_retrieve_context_recency_and_importance(tmp_path: Path) -> None:
    db_path = tmp_path / "recency.ltdb"
    day_ms = 86_400_000
    now_ms = 100 * day_ms

    with latticedb.Database(db_path, create=True) as db:
        db.create_node_fts_index("Memory", "text")
        with db.write() as txn:
            ids = txn.batch_insert_nodes(
                [
                    {
                        "labels": ["Memory"],
                        "properties": {
                            "text": "Architecture decision on vector quantization",
                            "valid_from": now_ms - 30 * day_ms,
                            "importance": 0.1,
                        },
                    },
                    {
                        "labels": ["Memory"],
                        "properties": {
                            "text": "Architecture decision on vector quantization two-tier SQ8",
                            "valid_from": now_ms,
                            "importance": 2.5,
                        },
                    },
                ]
            )
            txn.commit()

        ctx = db.retrieve_context(
            "Architecture decision vector quantization",
            recency_half_life_ms=2 * day_ms,
            reference_time_ms=now_ms,
            importance_property="importance",
            importance_weight=1.0,
        )
        assert len(ctx.nodes) == 2
        assert ctx.nodes[0].id == ids[1]
        assert ctx.nodes[0].score > ctx.nodes[1].score * 10.0
