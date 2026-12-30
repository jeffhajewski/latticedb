"""End-to-end tests for Content-Addressed Blobs and Zero-Copy Spans in Python."""

from __future__ import annotations

from pathlib import Path

import pytest

import latticedb
from latticedb import BlobsGcStats, LatticeError, Span


def test_spans_and_blobs_dedup_subspan_fts_ranged_reads_and_gc(tmp_path: Path) -> None:
    db_path = tmp_path / "spans.ltdb"
    doc_text = (
        "# Architecture\n"
        "Zero-copy spans reference BLAKE3-deduplicated compressed blobs.\n"
        "## Ranged Reads\n"
        "Stream any byte window without loading untouched chunks.\n"
    )

    with latticedb.Database(db_path, create=True) as db:
        db.create_node_fts_index("Chunk", "body")

        with db.write() as txn:
            full_span = txn.put_blob(doc_text, is_text=True)
            dup_span = txn.put_blob(doc_text.encode("utf-8"), is_text=True)
            assert isinstance(full_span, Span)
            assert full_span == dup_span
            assert full_span.offset == 0
            assert full_span.length == len(doc_text.encode("utf-8"))

            # Staged uncommitted read inside active write transaction
            assert txn.read_span_text(full_span, offset=0, max_length=14) == "# Architecture"

            sec1_bytes = "Zero-copy spans reference BLAKE3-deduplicated compressed blobs."
            off1 = doc_text.index(sec1_bytes)
            sec1_span = full_span.slice(off1, len(sec1_bytes))

            sec2_bytes = "Stream any byte window without loading untouched chunks."
            off2 = doc_text.index(sec2_bytes)
            sec2_span = full_span.slice(off2, len(sec2_bytes))

            doc_node = txn.create_node(labels=["Doc"], properties={"content": full_span})
            c1 = txn.create_node(labels=["Chunk"], properties={"idx": 1, "body": sec1_span})
            c2 = txn.create_node(labels=["Chunk"], properties={"idx": 2, "body": sec2_span})
            txn.create_edge(doc_node.id, c1.id, "HAS_CHUNK")
            txn.create_edge(doc_node.id, c2.id, "HAS_CHUNK")

            raw_bin = bytes([0x00, 0xFF, 0x80, 0x42, 0x10])
            bin_span = txn.put_blob(raw_bin, is_text=False)
            bin_node = txn.create_node(labels=["Artifact"], properties={"payload": bin_span})

            # List of spans for streamed agent output
            stream_node = txn.create_node(
                labels=["AgentStep"],
                properties={"pieces": [sec1_span, sec2_span]},
            )
            txn.commit()

        # Cypher LPR1 packed query returns Span objects directly without materializing text
        res = db.query(
            "MATCH (c:Chunk) WHERE c.body @@ 'BLAKE3' "
            "RETURN c.idx AS idx, c.body AS span, byte_size(c.body) AS sz, "
            "text(c.body) AS body, fts_highlight(c.body, 'BLAKE3') AS hl"
        )
        rows = list(res)
        assert len(rows) == 1
        assert rows[0]["idx"] == 1
        assert rows[0]["span"] == sec1_span
        assert rows[0]["sz"] == len(sec1_bytes)
        assert rows[0]["body"] == sec1_bytes
        assert "<em>BLAKE3</em>" in rows[0]["hl"]

        # Parameterized Span round-trip in Cypher
        param_rows = list(
            db.query(
                "RETURN $sp AS sp, text(subspan($sp, 0, 9)) AS prefix",
                parameters={"sp": sec1_span},
            )
        )
        assert param_rows[0]["sp"] == sec1_span
        assert param_rows[0]["prefix"] == "Zero-copy"

        # Ranged reads on Database handle (committed snapshot)
        assert db.read_span_text(sec2_span, offset=7, max_length=15) == "any byte window"
        with db.read() as rtxn:
            got_bin = rtxn.get_property(bin_node.id, "payload")
            assert got_bin == bin_span
            assert db.read_span(bin_span) == raw_bin
            got_pieces = rtxn.get_property(stream_node.id, "pieces")
            assert got_pieces == [sec1_span, sec2_span]

        # Reject implicit string operators on Span with explicit text() guidance
        with pytest.raises(LatticeError) as exc_info:
            db.query("MATCH (c:Chunk) WHERE c.body CONTAINS 'BLAKE3' RETURN c")
        assert "text(" in str(exc_info.value)

        gc_stats = db.blobs_gc()
        assert isinstance(gc_stats, BlobsGcStats)
        assert gc_stats.chunks_compacted >= 0
        assert gc_stats.bytes_reclaimed >= 0


def test_add_and_remove_label_updates_span_fts(tmp_path: Path) -> None:
    db_path = tmp_path / "span_label_fts.ltdb"
    with latticedb.Database(db_path, create=True) as db:
        db.create_node_fts_index("Current", "body")
        with db.write() as txn:
            sp = txn.put_blob("fn checkpoint_flush_journal() { sync_wal(); }", is_text=True)
            ver = txn.create_node(
                labels=["SymbolVersion"],
                properties={"qname": "wal::checkpoint", "body": sp},
            )
            assert list(db.query("MATCH (v:Current) WHERE v.body @@ 'checkpoint_flush_journal' RETURN v")) == []
            txn.add_label(ver.id, "Current")
            txn.commit()

        hits = list(
            db.query(
                "MATCH (v:Current) WHERE v.body @@ 'checkpoint_flush_journal' RETURN v.qname AS q"
            )
        )
        assert [r["q"] for r in hits] == ["wal::checkpoint"]

        with db.write() as txn:
            txn.remove_label(ver.id, "Current")
            txn.commit()

        after = list(
            db.query(
                "MATCH (v:Current) WHERE v.body @@ 'checkpoint_flush_journal' RETURN v.qname AS q"
            )
        )
        assert after == []
