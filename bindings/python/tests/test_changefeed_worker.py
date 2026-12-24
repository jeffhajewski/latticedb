"""Tests for reactive ChangefeedWorker."""

from __future__ import annotations

import time
from pathlib import Path
from typing import List

import numpy as np
import pytest

from latticedb import (
    ChangefeedWorker,
    Database,
    LatticeChangesTrimmedError,
    StreamRecord,
    Transaction,
)


def test_changefeed_worker_durable_resume_and_feedback_loop_prevention(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "worker.ltdb"
    processed_node_ids: List[int] = []

    with Database(
        db_path,
        create=True,
        enable_vectors=True,
        vector_dimensions=3,
    ) as db:
        with db.write() as txn:
            a1 = txn.create_node(
                labels=["Article"],
                properties={"body": "Graph databases unify vectors and FTS"},
            )
            _u1 = txn.create_node(
                labels=["User"],
                properties={"body": "Should be ignored by label filter"},
            )
            txn.commit()

        def enrich(events: List[StreamRecord], txn: Transaction) -> None:
            for ev in events:
                assert isinstance(ev.payload, dict)
                nid = ev.payload["node_id"]
                processed_node_ids.append(nid)
                txn.set_property(nid, "summary", f"enriched-{nid}")
                txn.set_vector(nid, "embedding", np.array([1.0, 0.0, 0.0], dtype=np.float32))

        worker1 = ChangefeedWorker(
            db,
            "article-enricher",
            enrich,
            labels=["Article"],
            properties=["body"],
            ignore_properties=["summary"],
        )

        # First step processes a1's body and writes summary + vector in the same txn.
        assert worker1.step() == 1
        assert processed_node_ids == [a1.id]
        saved_offset = worker1.current_offset()
        assert saved_offset > 0

        # The enrichment wrote `summary`, appending a new changefeed event.
        # Second step skips `summary` via ignore_properties and advances offset cleanly.
        assert worker1.step() == 0
        assert worker1.current_offset() > saved_offset
        assert worker1.step() == 0
        assert processed_node_ids == [a1.id]

        # Restart with a new worker instance sharing the same consumer name.
        with db.write() as txn:
            a2 = txn.create_node(
                labels=["Article"],
                properties={"body": "Second article after restart"},
            )
            txn.commit()

        worker2 = ChangefeedWorker(
            db,
            "article-enricher",
            enrich,
            labels=["Article"],
            properties=["body"],
            ignore_properties=["summary"],
        )
        assert worker2.drain() == 1
        assert processed_node_ids == [a1.id, a2.id]

        with db.read() as rtx:
            n1 = rtx.get_node(a1.id)
            n2 = rtx.get_node(a2.id)
            assert n1 is not None and n1.properties["summary"] == f"enriched-{a1.id}"
            assert n2 is not None and n2.properties["summary"] == f"enriched-{a2.id}"


def test_changefeed_worker_handler_failure_rolls_back_writes_and_offset(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "rollback.ltdb"
    with Database(db_path, create=True) as db:
        with db.write() as txn:
            node = txn.create_node(labels=["Task"], properties={"title": "run"})
            txn.commit()

        def failing_handler(events: List[StreamRecord], txn: Transaction) -> None:
            assert len(events) >= 1
            txn.set_property(node.id, "enriched", True)
            raise RuntimeError("boom")

        worker = ChangefeedWorker(db, "rollback-consumer", failing_handler)
        with pytest.raises(RuntimeError, match="boom"):
            worker.step()

        # Neither the enrichment property nor the consumer offset committed.
        assert db.get_stream_offset("__lattice_changes", "rollback-consumer") is None
        with db.read() as rtx:
            fetched = rtx.get_node(node.id)
            assert fetched is not None
            assert "enriched" not in fetched.properties


def test_changefeed_worker_trimmed_policy_and_background_thread(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "trimmed.ltdb"
    with Database(
        db_path,
        create=True,
        changefeed_retention="last:4",
    ) as db:
        with db.write() as txn:
            txn.create_node(labels=["Item"], properties={"n": 1})
            txn.commit()

        seen: List[int] = []
        strict_worker = ChangefeedWorker(
            db,
            "trim-consumer",
            lambda events, _txn: seen.extend(ev.sequence for ev in events),
            kinds=["node.insert"],
            on_trimmed="error",
        )
        assert strict_worker.step() == 1

        for i in range(5):
            with db.write() as txn:
                txn.create_node(labels=["Item"], properties={"n": i + 2})
                txn.commit()
        removed = db.trim_changefeed()
        assert removed > 0

        with pytest.raises(LatticeChangesTrimmedError):
            strict_worker.step()

        reset_seen: List[int] = []
        reset_worker = ChangefeedWorker(
            db,
            "trim-consumer",
            lambda events, _txn: reset_seen.extend(ev.sequence for ev in events),
            kinds=["node.insert"],
            on_trimmed="reset",
            poll_timeout_ms=25,
        )
        assert reset_worker.drain() >= 1
        assert len(reset_seen) >= 1

        # Background start/stop processes newly committed events reactively.
        before = len(reset_seen)
        with reset_worker:
            with db.write() as txn:
                txn.create_node(labels=["Item"], properties={"n": 99})
                txn.commit()
            deadline = time.monotonic() + 2.0
            while len(reset_seen) <= before and time.monotonic() < deadline:
                time.sleep(0.02)
        assert len(reset_seen) == before + 1
        assert not reset_worker.is_running
