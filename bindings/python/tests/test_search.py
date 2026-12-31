"""End-to-end tests for unified multi-field BM25F, hybrid RRF, and graph-aware Database.search."""

from __future__ import annotations

from pathlib import Path

import numpy as np

import latticedb
from latticedb import SearchHit


def test_database_search_multifield_quorum_hybrid_authority_and_dedup(tmp_path: Path) -> None:
    db_path = tmp_path / "unified_search.ltdb"

    with latticedb.Database(
        db_path,
        create=True,
        enable_vectors=True,
        vector_dimensions=4,
    ) as db:
        db.create_node_fts_index("Symbol", "name")
        db.create_node_fts_index("Symbol", "summary")
        db.create_node_fts_index("Symbol", "body")

        with db.write() as txn:
            file_a = txn.create_node(labels=["File"], properties={"path": "src/overlay.zig"})
            file_t = txn.create_node(labels=["File"], properties={"path": "tests/mock.zig"})

            body_can = txn.put_blob(
                "state machine executing readonly overlay replay across committed pages",
                is_text=True,
            )
            canonical = txn.create_node(
                labels=["Symbol"],
                properties={
                    "name": "vfs_overlay_engine",
                    "summary": "Coordinates checkpoint recovery",
                    "body": body_can,
                },
            )
            txn.create_edge(file_a.id, canonical.id, "DEFINES")

            body_sib = txn.put_blob(
                "sibling helper executing readonly overlay replay step two",
                is_text=True,
            )
            sibling = txn.create_node(
                labels=["Symbol"],
                properties={
                    "name": "vfs_overlay_chunk_2",
                    "summary": "Internal helper chunk",
                    "body": body_sib,
                },
            )
            txn.create_edge(file_a.id, sibling.id, "DEFINES")

            body_mock = txn.put_blob("mock readonly overlay replay", is_text=True)
            mock_stub = txn.create_node(
                labels=["Symbol"],
                properties={
                    "name": "mock_overlay_stub",
                    "summary": "Test mock",
                    "body": body_mock,
                },
            )
            txn.create_edge(file_t.id, mock_stub.id, "DEFINES")

            for _ in range(16):
                caller = txn.create_node(labels=["Caller"])
                txn.create_edge(caller.id, canonical.id, "CALLS")

            txn.set_vector(canonical.id, "embedding", np.array([1.0, 0.0, 0.0, 0.0], np.float32))
            txn.set_vector(sibling.id, "embedding", np.array([0.9, 0.1, 0.0, 0.0], np.float32))
            txn.set_vector(mock_stub.id, "embedding", np.array([0.8, 0.2, 0.0, 0.0], np.float32))
            txn.commit()

        # 1. Cross-field BM25F (`vfs` in name + `checkpoint` in summary + `committed` in body)
        cross_hits = db.search(
            "vfs checkpoint committed",
            label="Symbol",
            min_should_match=1.0,
            enable_vector=False,
        )
        assert len(cross_hits) == 1
        assert isinstance(cross_hits[0], SearchHit)
        assert cross_hits[0].node_id == canonical.id
        assert cross_hits[0].rank == 1

        # 2. Quorum + Graph Authority + Parent File Dedup + Hybrid Vector + Span Snippet
        hybrid_hits = db.search(
            "how does readonly overlay replay safely",
            label="Symbol",
            fields={"name": 4.0, "summary": 2.0, "body": 1.0},
            min_should_match=0.45,
            authority_weight=0.25,
            authority_edge="CALLS",
            parent_edge="DEFINES",
            max_per_parent=1,
            query_vector=np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32),
            highlight_property="body",
            limit=5,
        )
        assert len(hybrid_hits) >= 1
        assert hybrid_hits[0].node_id == canonical.id
        assert hybrid_hits[0].snippet is not None
        assert "<em>" in hybrid_hits[0].snippet
        assert all(h.node_id != sibling.id for h in hybrid_hits)

        # 3. Last-token B+Tree prefix autocomplete + ordered range & IN pre-filters
        db.create_node_property_index("Symbol", "updated_at")
        db.create_node_property_index("Symbol", "tier")
        with db.write() as txn:
            txn.set_property(canonical.id, "updated_at", 250)
            txn.set_property(canonical.id, "tier", "critical")
            txn.set_property(sibling.id, "updated_at", 260)
            txn.set_property(sibling.id, "tier", "helper")
            txn.set_property(mock_stub.id, "updated_at", 900)
            txn.set_property(mock_stub.id, "tier", "mock")
            txn.commit()

        prefix_hits = db.search(
            "checkpoint vfs_overl",
            label="Symbol",
            min_should_match=1.0,
            fuzzy_fallback=False,
            prefix_last_token=True,
            enable_vector=False,
        )
        assert len(prefix_hits) == 1
        assert prefix_hits[0].node_id == canonical.id

        range_hits = db.search(
            "readonly overlay",
            label="Symbol",
            filter_property="updated_at",
            filter_min=200,
            filter_max=300,
            score_calibration_weight=0.5,
            query_vector=np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32),
        )
        assert [h.node_id for h in range_hits] == [canonical.id, sibling.id]

        in_hits = db.search(
            "overlay",
            label="Symbol",
            filter_property="tier",
            filter_in=["critical", "mock"],
            enable_vector=False,
        )
        assert {h.node_id for h in in_hits} == {canonical.id, mock_stub.id}
