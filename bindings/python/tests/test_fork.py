"""Tests for instant Copy-on-Write db.fork() across memory and disk databases."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest

from latticedb import Database, LatticeLockTimeoutError


def test_fork_memory_isolation_temporal_branching_and_context_manager() -> None:
    db = Database(":memory:")
    db.open()
    db.create_node_fts_index("Memory", "text")
    db.create_node_vector_index("Memory", "emb", dimensions=4, metric="cosine")

    with db.write() as txn:
        base = txn.create_node(
            labels=["Memory"],
            properties={"text": "Agent uses staging bucket alpha", "valid_from": 1000},
        )
        txn.set_vector(base.id, "emb", np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32))
        txn.commit()

    # Active write transaction blocks fork with LatticeLockTimeoutError.
    wtxn = db.write()
    wtxn.__enter__()
    try:
        with pytest.raises(LatticeLockTimeoutError):
            db.fork()
    finally:
        wtxn.__exit__(None, None, None)

    branch_a = db.fork()
    with branch_a.fork() as branch_b:
        with branch_a.write() as txn:
            txn.set_property(base.id, "valid_to", 2000)
            repl = txn.create_node(
                labels=["Memory"],
                properties={"text": "Agent switched to bucket beta", "valid_from": 2000},
            )
            txn.set_vector(repl.id, "emb", np.array([0.9, 0.1, 0.0, 0.0], dtype=np.float32))
            txn.commit()

        with branch_b.write() as txn:
            txn.create_node(
                labels=["Memory"],
                properties={"text": "Agent stayed on bucket gamma", "valid_from": 2000},
            )
            txn.commit()

        # Close original parent BEFORE reading from branch_a or branch_b!
        db.close()

        ctx_a = branch_a.retrieve_context("Agent bucket", active_only=True)
        assert {n.id for n in ctx_a.nodes} == {repl.id}

        res_b = branch_b.query("MATCH (m:Memory) RETURN count(m) AS c")
        assert list(res_b)[0]["c"] == 2

    branch_a.close()


def test_fork_disk_database_preserves_snapshot_across_parent_writes_and_readonly(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "live_parent.lattice"
    with Database(db_path, create=True) as db:
        with db.write() as txn:
            for i in range(25):
                txn.create_node(labels=["Item"], properties={"ver": 1, "idx": i})
            txn.commit()

        forked = db.fork()

        # Mutate and checkpoint parent on disk while fork is alive.
        db.query("MATCH (i:Item) SET i.ver = 2")
        db.checkpoint("truncate")

    # Parent is now closed! Fork must still see version 1 and accept new writes.
    forked.query("CREATE (:Item {ver: 99, idx: 999})")
    v1_rows = list(forked.query("MATCH (i:Item) WHERE i.ver = 1 RETURN count(i) AS c"))
    assert v1_rows[0]["c"] == 25
    forked.close()

    # Forking a read-only disk database yields a writable in-memory sandbox without modifying disk.
    with Database(db_path, read_only=True) as ro_db:
        with ro_db.fork() as sandbox:
            sandbox.query("CREATE (:Item {ver: 3, idx: 100})")
            assert list(sandbox.query("MATCH (i:Item) RETURN count(i) AS c"))[0]["c"] == 26
        assert list(ro_db.query("MATCH (i:Item) RETURN count(i) AS c"))[0]["c"] == 25
