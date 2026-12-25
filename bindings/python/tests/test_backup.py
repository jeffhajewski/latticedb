"""Tests for online hot backup (Database.backup)."""

from __future__ import annotations

from pathlib import Path
import threading

import numpy as np
import pytest

from latticedb import (
    BackupStats,
    Database,
    LatticeInvalidArgError,
    LatticeLockTimeoutError,
)


def test_online_backup_with_active_readers_and_indexes(tmp_path: Path) -> None:
    src_path = tmp_path / "source.ltdb"
    dst_path = tmp_path / "backup.ltdb"

    with Database(src_path, create=True) as db:
        db.set_auto_checkpoint(0)
        db.create_node_fts_index("Doc", "body")
        db.create_node_vector_index("Doc", "emb", dimensions=4, metric="cosine")

        for i in range(40):
            with db.write() as txn:
                node = txn.create_node(
                    labels=["Doc"],
                    properties={"seq": i, "body": f"online hot backup document {i}"},
                )
                vec = np.array([float((i % 5) + 1), 0.5, 0.25, 0.125], dtype=np.float32)
                txn.set_vector(node.id, "emb", vec)
                txn.commit()

        # Active write transaction rejects backup with LatticeLockTimeoutError.
        with db.write() as _wtxn:
            with pytest.raises(LatticeLockTimeoutError):
                db.backup(dst_path)

        # Empty or same-path destination raises LatticeInvalidArgError.
        with pytest.raises(LatticeInvalidArgError):
            db.backup("")
        with pytest.raises(LatticeInvalidArgError):
            db.backup(src_path)

        # Active read-only transaction + concurrent reader threads run freely during backup.
        stop = threading.Event()
        errors: list[BaseException] = []
        probe = np.array([1.0, 0.5, 0.25, 0.125], dtype=np.float32)

        def reader_worker() -> None:
            while not stop.is_set():
                try:
                    rows = list(db.query("MATCH (d:Doc) RETURN count(d) AS cnt"))
                    assert rows[0]["cnt"] == 40
                    vhits = db.vector_search(probe, k=5, label="Doc", prop="emb")
                    assert len(vhits) == 5
                except BaseException as exc:  # pragma: no cover
                    errors.append(exc)
                    return

        threads = [threading.Thread(target=reader_worker) for _ in range(3)]
        for t in threads:
            t.start()

        try:
            with db.read() as ro_txn:
                assert len(ro_txn.get_nodes_by_label("Doc")) == 40
                stats = db.backup(dst_path)
        finally:
            stop.set()
            for t in threads:
                t.join()

        assert not errors
        assert isinstance(stats, BackupStats)
        assert stats.bytes_copied > 0
        assert stats.pages_copied > 0
        assert stats.duration_ns >= 0

        # Post-backup writes on source do not leak into the snapshot.
        with db.write() as txn:
            txn.create_node(labels=["Doc"], properties={"seq": 999, "body": "after backup"})
            txn.commit()

    # No -wal sidecar exists next to the freshly written standalone backup.
    assert dst_path.exists()
    assert not Path(f"{dst_path}-wal").exists()

    with Database(dst_path) as restored:
        rows = list(restored.query("MATCH (d:Doc) RETURN count(d) AS cnt"))
        assert rows[0]["cnt"] == 40
        assert restored.has_node_vector_index("Doc", "emb")
        vhits = restored.vector_search(probe, k=5, label="Doc", prop="emb")
        assert len(vhits) == 5
        fhits = restored.fts_search("Doc", "body", "backup", limit=10)
        assert len(fhits) == 10


def test_memory_database_backup_to_file(tmp_path: Path) -> None:
    dst_path = tmp_path / "from_memory.ltdb"
    with Database(":memory:", create=True) as mem_db:
        with mem_db.write() as txn:
            txn.create_node(labels=["Item"], properties={"name": "ephemeral"})
            txn.commit()
        stats = mem_db.backup(dst_path)
        assert stats.bytes_copied > 0

    with Database(dst_path) as restored:
        rows = list(restored.query("MATCH (i:Item) RETURN i.name AS name"))
        assert len(rows) == 1
        assert rows[0]["name"] == "ephemeral"
