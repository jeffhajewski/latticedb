"""Tests for Personalized PageRank and GraphRAG context retrieval in Python."""

from __future__ import annotations

import numpy as np
import pytest

from latticedb import Database, LatticeInvalidArgError


def test_personalized_pagerank_hub_suppression_and_txn_visibility() -> None:
    with Database(":memory:") as db:
        with db.write() as txn:
            seed_a = txn.create_node(labels=["Concept"], properties={"name": "A"})
            seed_b = txn.create_node(labels=["Concept"], properties={"name": "B"})
            bridge = txn.create_node(labels=["Bridge"], properties={"name": "SpecificBridge"})
            hub = txn.create_node(labels=["Hub"], properties={"name": "SuperHub"})

            txn.create_edge(seed_a.id, bridge.id, "RELATES_TO")
            txn.create_edge(seed_b.id, bridge.id, "RELATES_TO")
            txn.create_edge(seed_a.id, hub.id, "MENTIONS")
            txn.create_edge(seed_b.id, hub.id, "MENTIONS")

            for i in range(35):
                noise = txn.create_node(labels=["Noise"], properties={"i": i})
                txn.create_edge(hub.id, noise.id, "MENTIONS")

            # Uncommitted PPR works inside active transaction with weighted dict seeds!
            in_txn = txn.personalized_pagerank(
                {seed_a.id: 1.0, seed_b.id: 1.0},
                max_hops=2,
                max_results=10,
                penalize_hubs=True,
            )
            assert len(in_txn) >= 4
            txn.commit()

        ranked = db.personalized_pagerank(
            [seed_a.id, seed_b.id],
            damping=0.85,
            epsilon=1e-5,
            max_hops=2,
            max_results=10,
            penalize_hubs=True,
        )
        scores = {item.node_id: item for item in ranked}
        assert scores[seed_a.id].is_seed is True
        assert scores[seed_a.id].hop == 0
        assert scores[bridge.id].is_seed is False
        assert scores[bridge.id].hop == 1
        assert scores[bridge.id].score > scores[hub.id].score

        with pytest.raises(LatticeInvalidArgError):
            db.personalized_pagerank([seed_a.id], damping=1.5)


def test_retrieve_context_hybrid_rrf_ppr_temporal_and_token_budget() -> None:
    with Database(":memory:") as db:
        db.create_node_fts_index("Memory", "text")
        db.create_node_vector_index("Memory", "emb", dimensions=4, metric="cosine")

        with db.write() as txn:
            old_m = txn.create_node(
                labels=["Memory"],
                properties={
                    "text": "Project Helios uses Redis for session caching",
                    "valid_from": 1000,
                    "valid_to": 2000,
                },
            )
            txn.set_vector(old_m.id, "emb", np.array([1.0, 0.1, 0.0, 0.0], dtype=np.float32))

            cur_m = txn.create_node(
                labels=["Memory"],
                properties={
                    "text": "Project Helios replaced Redis with embedded LatticeDB",
                    "valid_from": 2000,
                },
            )
            txn.set_vector(cur_m.id, "emb", np.array([0.95, 0.2, 0.0, 0.0], dtype=np.float32))

            adr = txn.create_node(
                labels=["Decision"],
                properties={"title": "ADR-19 Zero-Dependency Agent Memory"},
            )
            txn.create_edge(cur_m.id, adr.id, "SUPPORTED_BY", properties={"weight": 0.95})
            txn.commit()

        ctx = db.retrieve_context(
            "Project Helios session",
            query_vector=[1.0, 0.15, 0.0, 0.0],
            max_hops=2,
            max_nodes=10,
            max_tokens=500,
            active_only=True,
        )
        node_ids = {n.id for n in ctx.nodes}
        assert old_m.id not in node_ids
        assert cur_m.id in node_ids
        assert adr.id in node_ids
        assert len(ctx.edges) == 1
        assert ctx.edges[0].edge_type == "SUPPORTED_BY"
        assert ctx.edges[0].properties["weight"] == pytest.approx(0.95)
        assert "ADR-19 Zero-Dependency Agent Memory" in ctx.text
        assert ctx.estimated_tokens > 0
        assert ctx.truncated is False

        # Point-in-time query at t=1500
        past = db.retrieve_context("Project Helios", as_of_ms=1500, max_hops=2)
        past_ids = {n.id for n in past.nodes}
        assert old_m.id in past_ids
        assert cur_m.id not in past_ids

        # Tight token budget truncates cleanly
        tight = db.retrieve_context("Project Helios", max_tokens=45)
        assert tight.truncated is True
        assert len(tight.nodes) == 1
