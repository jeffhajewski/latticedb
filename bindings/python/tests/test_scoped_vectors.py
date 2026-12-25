"""Tests for scoped per-(Label, property) vector indexes in Python bindings."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest

import latticedb


def test_scoped_vector_indexes_multi_metric_and_cypher(tmp_path: Path) -> None:
    db_path = tmp_path / "scoped_vectors.ltdb"
    with latticedb.Database(db_path, create=True, enable_vectors=False) as db:
        db.create_node_vector_index("Doc", "title_vec", 4, metric="cosine", m=16, ef_construction=128)
        db.create_node_vector_index("Doc", "body_vec", 3, metric="euclidean", m=12, ef_construction=100)

        assert db.has_node_vector_index("Doc", "title_vec") is True
        assert db.has_node_vector_index("Doc", "body_vec") is True
        assert db.has_node_vector_index("Doc", "other_vec") is False

        with db.write() as txn:
            d1 = txn.create_node(labels=["Doc"], properties={"name": "alpha"})
            d2 = txn.create_node(labels=["Doc"], properties={"name": "beta"})
            txn.set_vector(d1.id, "title_vec", np.array([3.0, 4.0, 0.0, 0.0], dtype=np.float32))
            txn.set_vector(d2.id, "title_vec", np.array([0.0, 0.0, 1.0, 0.0], dtype=np.float32))
            txn.set_vector(d1.id, "body_vec", np.array([0.0, 0.0, 0.0], dtype=np.float32))
            txn.set_vector(d2.id, "body_vec", np.array([5.0, 0.0, 0.0], dtype=np.float32))

            # Uncommitted transactional search
            txn_hits = txn.vector_search(
                np.array([4.8, 0.0, 0.0], dtype=np.float32),
                k=2,
                label="Doc",
                prop="body_vec",
            )
            assert len(txn_hits) == 2
            assert txn_hits[0].node_id == d2.id
            txn.commit()

        title_hits = db.vector_search(
            np.array([0.6, 0.8, 0.0, 0.0], dtype=np.float32),
            k=2,
            label="Doc",
            prop="title_vec",
        )
        assert len(title_hits) == 2
        assert title_hits[0].node_id == d1.id
        assert title_hits[0].distance == pytest.approx(0.0, abs=1e-4)

        with db.read() as ro:
            got = ro.get_vector(d1.id, "title_vec")
            assert got is not None
            assert np.allclose(got, np.array([0.6, 0.8, 0.0, 0.0], dtype=np.float32), atol=1e-5)

        cypher_res = db.query(
            "MATCH (d:Doc) WHERE d.body_vec <=> $q < 2.0 RETURN d.name",
            parameters={"q": np.array([5.0, 0.0, 0.0], dtype=np.float32)},
        )
        rows = list(cypher_res)
        assert len(rows) == 1
        assert rows[0]["d.name"] == "beta"

        with db.write() as txn:
            txn.remove_vector(d1.id, "title_vec")
            assert txn.get_vector(d1.id, "title_vec") is None
            txn.commit()

        db.drop_node_vector_index("Doc", "body_vec")
        assert db.has_node_vector_index("Doc", "body_vec") is False
        with pytest.raises(latticedb.LatticeUnsupportedError):
            db.vector_search(
                np.array([5.0, 0.0, 0.0], dtype=np.float32),
                k=2,
                label="Doc",
                prop="body_vec",
            )
