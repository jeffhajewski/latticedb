"""Tests for v0.25.0 FTS identifier sub-tokenization, Porter stemming, *infix*, and trigrams."""

from __future__ import annotations

from pathlib import Path

from latticedb import Database


def test_default_fts_identifier_splitting_and_stemming(tmp_path: Path) -> None:
    db_path = tmp_path / "fts_default.ltdb"
    with Database(str(db_path), create=True) as db:
        db.create_node_fts_index("Endpoint", "name")
        with db.write() as txn:
            n_v2 = txn.create_node(
                labels=["Endpoint"],
                properties={"name": "api_purchaseorder_2"},
            ).id
            n_v1 = txn.create_node(
                labels=["Endpoint"],
                properties={"name": "api_purchaseorder_1"},
            ).id
            n_camel = txn.create_node(
                labels=["Endpoint"],
                properties={"name": "parseXMLPurchaseOrders2"},
            ).id
            txn.commit()

        # Sub-identifier + stemmed plural matches both snake_case compounds
        hits = [r.node_id for r in db.fts_search("Endpoint", "name", "purchaseorder", limit=10)]
        assert set(hits) == {n_v1, n_v2}

        hits_plural = [
            r.node_id for r in db.fts_search("Endpoint", "name", "purchaseorders", limit=10)
        ]
        assert set(hits_plural) == {n_v1, n_v2}

        # Exact compound identifier matches only `_2`
        exact = [
            r.node_id for r in db.fts_search("Endpoint", "name", "api_purchaseorder_2", limit=10)
        ]
        assert exact == [n_v2]

        # camelCase + acronym + Porter stemming (`purchasing orders`)
        camel_hits = [
            r.node_id for r in db.fts_search("Endpoint", "name", "purchasing orders", limit=10)
        ]
        assert camel_hits == [n_camel]

        # Explicit *infix* wildcard works even without trigrams enabled
        # (`parsexmlpurchaseorders2` also contains `chaseord`!)
        infix_hits = [
            r.node_id for r in db.fts_search("Endpoint", "name", "*chaseord*", limit=10)
        ]
        assert set(infix_hits) == {n_v1, n_v2, n_camel}


def test_trigram_code_preset_infix_and_collision_filtering(tmp_path: Path) -> None:
    db_path = tmp_path / "fts_trigrams.ltdb"
    with Database(str(db_path), create=True) as db:
        db.create_node_fts_index("Code", "symbol", preset="code")
        with db.write() as txn:
            exact_id = txn.create_node(
                labels=["Code"], properties={"symbol": "order handler"}
            ).id
            compound_id = txn.create_node(
                labels=["Code"], properties={"symbol": "api_purchaseorder_2"}
            ).id
            query_id = txn.create_node(
                labels=["Code"], properties={"symbol": "api_querybuilder_2"}
            ).id
            _collision_id = txn.create_node(
                labels=["Code"], properties={"symbol": "cord murder mystery"}
            ).id
            txn.commit()

    # Reopen to verify persisted FtsIndexOptions (`trigrams=True`)
    with Database(str(db_path), create=False) as db:
        order_hits = db.fts_search("Code", "symbol", "order", limit=10)
        assert [r.node_id for r in order_hits] == [exact_id, compound_id]
        assert order_hits[0].score > order_hits[1].score

        # Stemming turns "query" -> "queri", yet folded trigram fallback still finds querybuilder
        q_hits = db.fts_search("Code", "symbol", "query", limit=10)
        assert [r.node_id for r in q_hits] == [query_id]

        # Cypher @@ uses the same trigram + witness pipeline
        rows = list(
            db.query(
                "MATCH (c:Code) WHERE c.symbol @@ '*chaseord*' RETURN id(c) AS id"
            )
        )
        assert [int(r["id"]) for r in rows] == [compound_id]
