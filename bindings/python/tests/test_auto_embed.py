"""Tests for declarative AutoEmbedder pipelines in Python."""

from __future__ import annotations

from typing import List

import numpy as np

from latticedb import AutoEmbedder, Database


def test_auto_embedder_backfill_live_sync_removal_and_no_feedback_loop() -> None:
    calls: List[str] = []

    def toy_embed(text: str) -> List[float]:
        calls.append(text)
        if "graph" in text.lower():
            return [1.0, 0.0, 0.0, 0.0]
        if "vector" in text.lower():
            return [0.0, 1.0, 0.0, 0.0]
        return [0.0, 0.0, 1.0, 0.0]

    with Database(":memory:") as db:
        # Pre-existing nodes before pipeline attaches
        with db.write() as txn:
            n1 = txn.create_node(
                labels=["Article"],
                properties={"title": "Graph Engines", "body": "Fast local traversal"},
            )
            n2 = txn.create_node(
                labels=["Article"],
                properties={"title": "Empty", "body": ""},
            )
            txn.commit()

        pipeline = db.auto_embed(
            "Article",
            ["title", "body"],
            vector_property="body_vec",
            dimensions=4,
            embedder=toy_embed,
        )
        assert isinstance(pipeline, AutoEmbedder)
        assert db.has_node_vector_index("Article", "body_vec")

        # Backfill embeds both existing articles once, and repeating without force skips them.
        assert pipeline.backfill() == 2
        assert pipeline.backfill() == 0
        calls.clear()

        # Drain past initial setup events so we test incremental sync cleanly.
        pipeline.drain()
        calls.clear()

        # Live node insert + property update in separate commits
        with db.write() as txn:
            n3 = txn.create_node(
                labels=["Article"],
                properties={"title": "Vector Indexing", "body": "Scoped HNSW storage"},
            )
            txn.commit()

        pipeline.drain()
        assert len(calls) == 1
        assert "Vector Indexing\n\nScoped HNSW storage" == calls[0]

        # Calling drain() again does NOT re-trigger on its own body_vec write!
        calls.clear()
        pipeline.drain()
        assert calls == []

        hits = db.vector_search(
            np.array([0.0, 1.0, 0.0, 0.0], dtype=np.float32),
            k=2,
            label="Article",
            prop="body_vec",
        )
        assert hits[0].node_id == n3.id

        # Clearing source text removes the vector from the scoped HNSW index!
        db.query(f"MATCH (a:Article) WHERE id(a) = {n3.id} SET a.title = null, a.body = null")
        pipeline.drain()
        with db.read() as rtxn:
            assert rtxn.get_vector(n3.id, "body_vec") is None
            assert rtxn.get_vector(n1.id, "body_vec") is not None
            assert rtxn.get_vector(n2.id, "body_vec") is not None
