"""Tests for LocalEmbedder, AgentMemoryToolkit, SnapshotSession, and sync_snapshot."""

from __future__ import annotations

from pathlib import Path
from typing import List, Optional, Sequence, Tuple

import numpy as np

import latticedb
from latticedb.embedding import LocalEmbedder


def test_local_embedder_batch_and_auto_embedder(tmp_path: Path) -> None:
    batch_calls: List[int] = []

    def fake_batch(texts: Sequence[str]) -> List[List[float]]:
        batch_calls.append(len(texts))
        out: List[List[float]] = []
        for t in texts:
            lower = t.lower()
            out.append(
                [
                    1.0 if "graph" in lower else 0.0,
                    1.0 if "vector" in lower else 0.0,
                    1.0 if "agent" in lower else 0.0,
                    float(len(t)) / 100.0,
                ]
            )
        return out

    embedder = LocalEmbedder(batch_fn=fake_batch, dimensions=4, normalize=True)
    v = embedder.embed("graph agent")
    assert v.shape == (4,)
    assert abs(float(np.linalg.norm(v)) - 1.0) < 1e-5
    assert batch_calls == [1]

    db_path = tmp_path / "local_embed.ltdb"
    with latticedb.Database(db_path, create=True) as db:
        with db.write() as txn:
            txn.batch_insert_nodes(
                [
                    {"labels": ["Note"], "properties": {"text": "Graph memory engine"}},
                    {"labels": ["Note"], "properties": {"text": "Vector quantization SQ8"}},
                    {"labels": ["Note"], "properties": {"text": "Agent hybrid recall"}},
                ]
            )
            txn.commit()

        pipeline = db.auto_embed("Note", "text", embedder=embedder)
        embedded = pipeline.backfill()
        assert embedded == 3
        # All 3 nodes backfilled in a single batch inference call!
        assert batch_calls[-1] == 3

        hits = db.vector_search(embedder.embed("vector"), label="Note", prop="embedding", k=1)
        assert len(hits) == 1


def test_agent_memory_toolkit_branch_and_openai_tools(tmp_path: Path) -> None:
    embedder = LocalEmbedder(backend="hash", dimensions=32)
    db_path = tmp_path / "toolkit.ltdb"
    with latticedb.Database(db_path, create=True) as db:
        toolkit = latticedb.AgentMemoryToolkit(db, embedder=embedder)
        tools = toolkit.openai_tools()
        assert len(tools) == 5

        res_rem = toolkit.execute_tool(
            "lattice_remember",
            '{"text": "LatticeDB fuses BM25, HNSW, and Personalized PageRank", '
            '"entities": ["LatticeDB", "PageRank"], "importance": 2.0}',
        )
        assert isinstance(res_rem["memory_id"], int)

        # Typo surface form resolves to the existing LatticeDB entity!
        res_link = toolkit.execute_tool(
            "lattice_link_entities",
            {"source": "LaticeDB", "relation": "USES", "target": "PageRank"},
        )
        assert isinstance(res_link["edge_id"], int)

        entity_rows = list(db.query("MATCH (e:Entity) RETURN count(e) AS c"))
        assert entity_rows[0]["c"] == 2

        # Speculative CoW branch that gets merged on exit
        with toolkit.branch(commit_on_exit=True) as speculative:
            speculative.remember(
                "CoW forks share unmodified 4 KB pages in memory",
                entities=["LatticeDB"],
            )
            delta = speculative.diff(toolkit)
            assert delta["is_empty"] is False

        recall_out = toolkit.execute_tool(
            "lattice_recall",
            {"query": "Personalized PageRank and CoW forks", "max_tokens": 1000},
        )
        assert recall_out["node_count"] >= 2
        assert "LatticeDB" in recall_out["text"]


def test_sync_snapshot_three_way_cas_rebase() -> None:
    # Simulate an S3/R2 object bucket with optimistic concurrency ETag checks
    remote_blob: Optional[bytes] = None
    remote_etag = "v0"

    # Seed initial shared ancestor snapshot with 1 entity
    with latticedb.Database(":memory:") as seed:
        with seed.write() as txn:
            txn.batch_insert_nodes([{"labels": ["Entity"], "properties": {"name": "SharedRoot"}}])
            txn.commit()
        remote_blob = seed.serialize()
        remote_etag = "v1"

    concurrent_injected = False

    def pull() -> Tuple[Optional[bytes], str]:
        return remote_blob, remote_etag

    def push(new_bytes: bytes, expected_etag: str) -> bool:
        nonlocal remote_blob, remote_etag, concurrent_injected
        if not concurrent_injected:
            # Simulate another serverless agent committing to S3/R2 right before our PutObject!
            concurrent_injected = True
            assert remote_blob is not None
            with latticedb.SnapshotSession.from_bytes(remote_blob) as peer:
                with peer.db.write() as txn:
                    txn.batch_insert_nodes(
                        [{"labels": ["Memory"], "properties": {"text": "Written by Worker B"}}]
                    )
                    txn.commit()
                remote_blob = peer.export_bytes()
                remote_etag = "v2"

        if expected_etag != remote_etag:
            return False
        remote_blob = new_bytes
        remote_etag = f"v{int(remote_etag[1:]) + 1}"
        return True

    def worker_a_mutate(db: latticedb.Database) -> int:
        with db.write() as txn:
            ids = txn.batch_insert_nodes(
                [{"labels": ["Memory"], "properties": {"text": "Written by Worker A"}}]
            )
            txn.commit()
            return ids[0]

    _, rebases = latticedb.sync_snapshot(pull=pull, push=push, mutate=worker_a_mutate)
    assert rebases == 1
    assert remote_etag == "v3"
    assert remote_blob is not None

    with latticedb.deserialize(remote_blob, copy=False) as final_db:
        texts = sorted(
            str(r["t"]) for r in final_db.query("MATCH (m:Memory) RETURN m.text AS t")
        )
        assert texts == ["Written by Worker A", "Written by Worker B"]
        roots = list(final_db.query("MATCH (e:Entity {name: 'SharedRoot'}) RETURN count(e) AS c"))
        assert roots[0]["c"] == 1
