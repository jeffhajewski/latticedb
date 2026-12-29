"""Tests for Moat #1 temporal integrity, keyed upsert, provenance closure, and filtered search."""

from __future__ import annotations

import numpy as np
import pytest

from latticedb import (
    Database,
    LatticeNotFoundError,
    LatticeUnsupportedError,
)


def test_upsert_node_by_key_and_has_vector() -> None:
    with Database(":memory:", enable_vectors=True, vector_dimensions=4) as db:
        db.create_node_vector_index("Entity", "scoped_vec", dimensions=3, metric="cosine")

        # Refuses unindexed (Entity, ext_id) upsert rather than scanning O(N)
        with db.write() as txn:
            with pytest.raises(LatticeUnsupportedError):
                txn.upsert_node_by_key("Entity", "ext_id", "e-1", {"name": "Alice"})

        db.create_node_property_index("Entity", "ext_id")

        with db.write() as txn:
            first = txn.upsert_node_by_key(
                "Entity",
                "ext_id",
                "e-1",
                {"name": "Alice", "draft": "tmp", "version": 1},
            )
            assert first.created is True

            second = txn.upsert_node_by_key(
                "Entity",
                "ext_id",
                "e-1",
                {"name": "Alice Smith", "draft": None, "version": 2},
            )
            assert second.created is False
            assert second.node_id == first.node_id

            assert txn.has_vector(first.node_id, "embedding") is False
            assert txn.has_vector(first.node_id, "scoped_vec") is False

            txn.set_vector(
                first.node_id,
                "embedding",
                np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32),
            )
            txn.set_vector(
                first.node_id,
                "scoped_vec",
                np.array([0.0, 1.0, 0.0], dtype=np.float32),
            )
            assert txn.has_vector(first.node_id, "embedding") is True
            assert txn.has_vector(first.node_id, "scoped_vec") is True

            with pytest.raises(LatticeNotFoundError):
                txn.has_vector(999999, "embedding")

            txn.commit()

        with db.write() as txn:
            node = txn.get_node(first.node_id)
            assert node is not None
            assert node.properties["name"] == "Alice Smith"
            assert node.properties["version"] == 2
            assert "draft" not in node.properties

            txn.remove_vector(first.node_id, "embedding")
            txn.remove_vector(first.node_id, "scoped_vec")
            assert txn.has_vector(first.node_id, "embedding") is False
            assert txn.has_vector(first.node_id, "scoped_vec") is False
            txn.commit()


def test_assert_temporal_edge_and_cypher_as_of() -> None:
    t1 = 1_700_000_000_000
    t2 = 1_710_000_000_000

    with Database(":memory:") as db:
        with db.write() as txn:
            alice = txn.create_node(labels=["Person"], properties={"name": "Alice"})
            stripe = txn.create_node(labels=["Company"], properties={"name": "Stripe"})
            anthropic = txn.create_node(labels=["Company"], properties={"name": "Anthropic"})

            r1 = txn.assert_temporal_edge(
                alice.id,
                stripe.id,
                "WORKS_AT",
                t1,
                properties={"role": "Engineer"},
            )
            assert r1.superseded_count == 0

            r2 = txn.assert_temporal_edge(
                alice.id,
                anthropic.id,
                "WORKS_AT",
                t2,
                properties={"role": "Researcher"},
            )
            assert r2.superseded_count == 1
            assert r2.edge_id != r1.edge_id

            # Same-target coalescing updates properties in place
            r3 = txn.assert_temporal_edge(
                alice.id,
                anthropic.id,
                "WORKS_AT",
                t2 + 1000,
                properties={"role": "Staff Researcher"},
            )
            assert r3.superseded_count == 0
            assert r3.edge_id == r2.edge_id
            txn.commit()

        q = "MATCH (p:Person)-[:WORKS_AT]->(c:Company) AS OF $ts RETURN c.name AS company"
        rows_t1 = list(db.query(q, parameters={"ts": t1 + 50}))
        assert [r["company"] for r in rows_t1] == ["Stripe"]

        rows_t2 = list(db.query(q, parameters={"ts": t2}))
        assert [r["company"] for r in rows_t2] == ["Anthropic"]


@pytest.mark.parametrize("mode", ["tombstone", "hard_delete"])
def test_forget_closure_three_level_provenance_dag(mode: str) -> None:
    with Database(":memory:", enable_vectors=True, vector_dimensions=4) as db:
        db.create_node_fts_index("Doc", "text")

        with db.write() as txn:
            msg = txn.create_node(
                labels=["Doc"],
                properties={"qid": "m-1", "text": "secret codename zephyr"},
            )
            chunk = txn.create_node(
                labels=["Doc"],
                properties={"qid": "ch-1", "text": "zephyr chunk detail"},
            )
            claim = txn.create_node(
                labels=["Doc"],
                properties={"qid": "cl-1", "text": "claim derived from zephyr"},
            )
            summary = txn.create_node(
                labels=["Doc"],
                properties={"qid": "s-1", "text": "summary compiling zephyr"},
            )
            live = txn.create_node(
                labels=["Doc"],
                properties={"qid": "live-1", "text": "public documentation"},
            )

            for nid, vec in [
                (msg.id, [1.0, 0.0, 0.0, 0.0]),
                (chunk.id, [0.98, 0.05, 0.0, 0.0]),
                (claim.id, [0.95, 0.1, 0.0, 0.0]),
                (summary.id, [0.92, 0.15, 0.0, 0.0]),
                (live.id, [0.0, 0.0, 1.0, 0.0]),
            ]:
                txn.set_vector(nid, "embedding", np.array(vec, dtype=np.float32))

            txn.create_edge(msg.id, chunk.id, "HAS_CHUNK")
            txn.create_edge(claim.id, msg.id, "EVIDENCED_BY")
            txn.create_edge(summary.id, claim.id, "DERIVED_FROM")

            stats = txn.forget_closure(
                [msg.id],
                mode=mode,
                preserve_property="qid",
                timestamp_ms=1_750_000_000_000,
            )
            assert stats.roots_processed == 1
            assert stats.derived_affected == 3
            txn.commit()

        assert db.fts_search("Doc", "text", "zephyr", limit=10) == []
        vec_hits = db.vector_search(np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32), k=10)
        assert [h.node_id for h in vec_hits] == [live.id]

        with db.read() as txn:
            if mode == "hard_delete":
                assert txn.get_node(summary.id) is None
            else:
                tomb = txn.get_node(summary.id)
                assert tomb is not None
                assert tomb.properties == {
                    "qid": "s-1",
                    "deleted": True,
                    "deleted_at": 1_750_000_000_000,
                }


def test_prefiltered_search_and_numeric_window_retrieve_context() -> None:
    with Database(":memory:", enable_vectors=True, vector_dimensions=4) as db:
        db.create_node_fts_index("Memory", "text")
        db.create_node_vector_index("Memory", "emb", dimensions=4, metric="cosine")
        db.create_node_property_index("Memory", "tenant_id")

        tenant_b_ids = []
        with db.write() as txn:
            a_vec = np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)
            for _ in range(500):
                n = txn.create_node(
                    labels=["Memory"],
                    properties={
                        "tenant_id": "A",
                        "text": "nebula billing pipeline nebula billing pipeline",
                        "valid_from": 1_000,
                        "valid_to": 2_000,
                    },
                )
                txn.set_vector(n.id, "embedding", a_vec)
                txn.set_vector(n.id, "emb", a_vec)

            for idx, (vf, vt) in enumerate([(5_000, 6_000), (8_000, 9_000)]):
                b_vec = np.array([0.82, 0.57, 0.0, 0.0], dtype=np.float32)
                b = txn.create_node(
                    labels=["Memory"],
                    properties={
                        "tenant_id": "B",
                        "text": f"nebula billing milestone {idx}",
                        "valid_from": vf,
                        "valid_to": vt,
                    },
                )
                txn.set_vector(b.id, "embedding", b_vec)
                txn.set_vector(b.id, "emb", b_vec)
                tenant_b_ids.append(b.id)

            txn.commit()

        q_vec = np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)
        v_hits = db.vector_search_filtered(
            q_vec,
            "tenant_id",
            "B",
            k=5,
            label="Memory",
            prop="emb",
        )
        assert {h.node_id for h in v_hits} == set(tenant_b_ids)

        f_hits = db.fts_search_filtered("Memory", "text", "nebula billing", "tenant_id", "B", limit=5)
        assert {h.node_id for h in f_hits} == set(tenant_b_ids)

        ctx = db.retrieve_context(
            "nebula billing",
            query_vector=q_vec,
            vector_label="Memory",
            vector_property="emb",
            max_nodes=5,
            filter_property="tenant_id",
            filter_value="B",
        )
        assert {n.id for n in ctx.nodes} == set(tenant_b_ids)

        # Numeric window [4800, 6200] with window_strict=True surfaces only the in-window event!
        win_ctx = db.retrieve_context(
            "unrelated query phrase",
            window_start_ms=4_800,
            window_end_ms=6_200,
            window_strict=True,
            filter_property="tenant_id",
            filter_value="B",
        )
        assert [n.id for n in win_ctx.nodes] == [tenant_b_ids[0]]
