#!/usr/bin/env python3
"""Paper 1 (ACM SIGOPS ATC '27) Experiment E6:
Real Multi-Session Agent Memory Evaluation on LongMemEval (Production Agent-Memory Schema).

Evaluates three storage designs on real multi-session user-assistant conversations from the
LongMemEval benchmark (`dev.json` + `heldout.json`, MIT license; automatic deterministic
fallback if external split files are absent):
  1. Legacy Inline Graph Store (< v0.25): `propertiesJson`, `searchText`, `systemPrompt`, and
     overlapping `Chunk` windows stored as inline node strings.
  2. SQLite 3 Agent Memory Store (`WAL` + `FTS5` over `sessions`, `messages`, `chunks`).
  3. Span + BLOBS Graph Store (v0.25): `16B Span` (`put_blob` for payloads >= 256 B), BLAKE3
     deduplication of repeated system prompts & duplicate turns, zero-copy UTF-8 `Span.slice`
     (`subspan`) for `Chunk` nodes over parent `Message` blobs, and <= 128 B inline FTS.
"""

from __future__ import annotations

import argparse
from contextlib import ExitStack
import json
import sqlite3
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "bindings" / "python" / "src"))

import latticedb  # noqa: E402
from latticedb.types import Span  # noqa: E402

DEFAULT_SPLITS = [
    Path("/Users/jeff/github/quipu/artifacts/experiments/e1-study-splits/dev.json"),
    Path("/Users/jeff/github/quipu/artifacts/experiments/e1-study-splits/heldout.json"),
]

SPAN_INLINE_THRESHOLD = 256

AGENT_SYSTEM_PROMPT = (
    "You are a longitudinal episodic + semantic memory agent. Across multi-session user "
    "dialogues, extract durable Facts, Preferences, Procedures, Assertions, and Entities; "
    "link every derived claim via EVIDENCED_BY edges to its source Turn, Message, and Chunk; "
    "track temporal validity [valid_from, valid_to) and supersede contradicted claims rather "
    "than overwriting history; maintain salience and accessCount scores on retrieved memories; "
    "and use isolated copy-on-write fork() branches during metathinking hypothesis synthesis.\n"
    * 12
)  # ~6.2 KiB realistic production system prompt attached per session


@dataclass(frozen=True)
class TraceChunk:
    byte_off: int
    byte_len: int
    text: str


@dataclass(frozen=True)
class TraceMessage:
    qid: str
    role: str
    content: str
    content_utf8: bytes
    props_json: str
    salience: int
    chunks: list[TraceChunk]


@dataclass(frozen=True)
class TraceSession:
    qid: str
    scenario_id: str
    session_props_json: str
    messages: list[TraceMessage]


def pct(vals: list[float], q: float) -> float:
    if not vals:
        return 0.0
    ordered = sorted(vals)
    idx = min(len(ordered) - 1, max(0, int(round((len(ordered) - 1) * q))))
    return ordered[idx]


def db_disk_bytes(path: Path) -> int:
    total = 0
    for suffix in ("", "-wal", "-shm", "-journal"):
        p = Path(str(path) + suffix)
        if p.exists():
            total += p.stat().st_size
    return total


def utf8_window_chunks(raw: bytes, window: int = 640, stride: int = 480) -> list[TraceChunk]:
    """Slice `raw` UTF-8 bytes into overlapping valid-UTF-8 `subspan` windows."""
    n = len(raw)
    if n <= window:
        return [TraceChunk(0, n, raw.decode("utf-8"))]
    out: list[TraceChunk] = []
    pos = 0
    while pos < n:
        # Advance start to UTF-8 character boundary
        while pos < n and (raw[pos] & 0xC0) == 0x80:
            pos += 1
        if pos >= n:
            break
        end = min(n, pos + window)
        while end < n and (raw[end] & 0xC0) == 0x80:
            end -= 1
        if end <= pos:
            end = n
        out.append(TraceChunk(pos, end - pos, raw[pos:end].decode("utf-8")))
        if end == n:
            break
        pos += stride
    return out


def load_longmemeval_corpus(
    split_paths: list[Path], max_sessions: int
) -> tuple[list[TraceSession], list[str], str]:
    sessions: list[TraceSession] = []
    queries: list[str] = []
    available = [p for p in split_paths if p.exists()]

    if available:
        msg_seq = 0
        for sp in available:
            data = json.loads(sp.read_text(encoding="utf-8"))
            for scen in data.get("scenarios", []):
                scen_id = str(scen.get("scenarioId", "scen"))
                for qobj in scen.get("queries", []):
                    qtxt = str(qobj.get("question") or qobj.get("query") or "").strip()
                    if qtxt:
                        queries.append(qtxt)
                for ev in scen.get("events", []):
                    if len(sessions) >= max_sessions:
                        break
                    ev_id = str(ev.get("eventId", f"ev_{len(sessions)}"))
                    sess_qid = f"q_sess_{len(sessions)}_{ev_id}"
                    sess_props = json.dumps(
                        {
                            "qid": sess_qid,
                            "scenarioId": scen_id,
                            "eventId": ev_id,
                            "systemPrompt": AGENT_SYSTEM_PROMPT,
                            "state": "active",
                        },
                        ensure_ascii=False,
                    )
                    t_msgs: list[TraceMessage] = []
                    for m in ev.get("messages", []):
                        content = str(m.get("content") or "").strip()
                        if not content:
                            continue
                        role = str(m.get("role") or "user")
                        msg_seq += 1
                        mqid = f"q_msg_{msg_seq}"
                        salience = (msg_seq * 37) % 100
                        pjson = json.dumps(
                            {
                                "qid": mqid,
                                "sessionId": sess_qid,
                                "role": role,
                                "salience": salience,
                                "accessCount": 1,
                                "content": content,
                            },
                            ensure_ascii=False,
                        )
                        raw = content.encode("utf-8")
                        chunks = utf8_window_chunks(raw) if len(raw) >= 384 else []
                        t_msgs.append(
                            TraceMessage(
                                qid=mqid,
                                role=role,
                                content=content,
                                content_utf8=raw,
                                props_json=pjson,
                                salience=salience,
                                chunks=chunks,
                            )
                        )
                    if t_msgs:
                        sessions.append(
                            TraceSession(
                                qid=sess_qid,
                                scenario_id=scen_id,
                                session_props_json=sess_props,
                                messages=t_msgs,
                            )
                        )
                if len(sessions) >= max_sessions:
                    break
            if len(sessions) >= max_sessions:
                break
        source_desc = f"Real LongMemEval splits ({', '.join(p.name for p in available)})"
    else:
        # Deterministic fallback for standalone external artifact reproduction
        topics = [
            "ceramic cookware maintenance and non-toxic thermal coating durability",
            "distributed Raft consensus log compaction and snapshot transfer latency",
            "PostgreSQL B-tree page split amplification on UUID primary keys",
            "kubernetes pod disruption budgets during rolling statefulset upgrades",
            "compiler SSA dominance frontier construction and phi-node elimination",
        ]
        msg_seq = 0
        for s in range(max_sessions):
            sess_qid = f"q_sess_{s}"
            sess_props = json.dumps(
                {"qid": sess_qid, "systemPrompt": AGENT_SYSTEM_PROMPT, "state": "active"}
            )
            t_msgs = []
            for t in range(8):
                msg_seq += 1
                topic = topics[(s + t) % len(topics)]
                content = (f"Turn {t} in session {s} discussing {topic}. " * 18).strip()
                raw = content.encode("utf-8")
                mqid = f"q_msg_{msg_seq}"
                salience = (msg_seq * 37) % 100
                pjson = json.dumps(
                    {"qid": mqid, "role": "assistant" if t % 2 else "user", "content": content}
                )
                chunks = utf8_window_chunks(raw)
                t_msgs.append(TraceMessage(mqid, "user", content, raw, pjson, salience, chunks))
            sessions.append(TraceSession(sess_qid, f"scen_{s // 20}", sess_props, t_msgs))
        queries = [
            "ceramic cookware non-toxic coating",
            "Raft consensus snapshot compaction",
            "B-tree page split UUID amplification",
            "rolling statefulset pod disruption",
        ]
        source_desc = "Deterministic synthetic multi-session fallback"

    return sessions, queries, source_desc


def sanitize_fts_query(raw_q: str) -> str:
    words = [
        "".join(ch for ch in tok if ch.isalnum())
        for tok in raw_q.split()
    ]
    keep = [w for w in words if len(w) >= 4][:4]
    return " ".join(keep) if keep else "understand instructions"


def run_lattice_variant(
    db_path: Path,
    sessions: list[TraceSession],
    queries: list[str],
    use_spans: bool,
) -> dict[str, float]:
    t0 = time.perf_counter()
    db = latticedb.Database(db_path, create=True, enable_vectors=False, cache_size_mb=32)
    db.open()
    db.create_node_fts_index("QuipuSearchable", "searchText")

    session_ids: list[int] = []
    message_ids: list[int] = []

    batch_size = 50
    for bstart in range(0, len(sessions), batch_size):
        batch = sessions[bstart : bstart + batch_size]
        with db.write() as txn:
            for sess in batch:
                snid = txn.create_node(
                    labels=["Session", "QuipuNode"],
                    properties={"qid": sess.qid, "quipuLabel": "Session"},
                ).id
                session_ids.append(snid)
                sbytes = sess.session_props_json.encode("utf-8")
                if use_spans and len(sbytes) >= SPAN_INLINE_THRESHOLD:
                    txn.set_property(snid, "propertiesJson", txn.put_blob(sbytes, is_text=True))
                    txn.set_property(
                        snid,
                        "systemPrompt",
                        txn.put_blob(AGENT_SYSTEM_PROMPT.encode("utf-8"), is_text=True),
                    )
                else:
                    txn.set_property(snid, "propertiesJson", sess.session_props_json)
                    txn.set_property(snid, "systemPrompt", AGENT_SYSTEM_PROMPT)

                prev_mid: int | None = None
                for msg in sess.messages:
                    mnid = txn.create_node(
                        labels=["Message", "QuipuNode", "QuipuSearchable"],
                        properties={
                            "qid": msg.qid,
                            "quipuLabel": "Message",
                            "role": msg.role,
                            "salience": msg.salience,
                            "accessCount": 1,
                        },
                    ).id
                    message_ids.append(mnid)
                    txn.create_edge(snid, mnid, "HAS_MESSAGE")
                    if prev_mid is not None:
                        txn.create_edge(prev_mid, mnid, "NEXT_MESSAGE")
                    prev_mid = mnid

                    pbytes = msg.props_json.encode("utf-8")
                    cbytes = msg.content_utf8
                    msg_content_span: Span | None = None
                    if use_spans and len(pbytes) >= SPAN_INLINE_THRESHOLD:
                        txn.set_property(
                            mnid, "propertiesJson", txn.put_blob(pbytes, is_text=True)
                        )
                    else:
                        txn.set_property(mnid, "propertiesJson", msg.props_json)

                    if use_spans and len(cbytes) >= SPAN_INLINE_THRESHOLD:
                        msg_content_span = txn.put_blob(cbytes, is_text=True)
                        txn.set_property(mnid, "searchText", msg_content_span)
                    else:
                        txn.set_property(mnid, "searchText", msg.content)

                    for cidx, ch in enumerate(msg.chunks):
                        cqid = f"{msg.qid}_ch{cidx}"
                        cnid = txn.create_node(
                            labels=["Chunk", "QuipuNode", "QuipuSearchable"],
                            properties={
                                "qid": cqid,
                                "quipuLabel": "Chunk",
                                "salience": msg.salience,
                            },
                        ).id
                        txn.create_edge(mnid, cnid, "HAS_CHUNK")
                        if use_spans and msg_content_span is not None:
                            # Zero-copy 16B subspan slice over the parent Message blob!
                            cspan = msg_content_span.slice(ch.byte_off, ch.byte_len)
                            txn.set_property(cnid, "searchText", cspan)
                            cmeta = json.dumps(
                                {"qid": cqid, "parentQid": msg.qid, "chunkIndex": cidx}
                            )
                            txn.set_property(cnid, "propertiesJson", cmeta)
                        else:
                            cprops = json.dumps(
                                {
                                    "qid": cqid,
                                    "parentQid": msg.qid,
                                    "chunkIndex": cidx,
                                    "content": ch.text,
                                },
                                ensure_ascii=False,
                            )
                            txn.set_property(cnid, "propertiesJson", cprops)
                            txn.set_property(cnid, "searchText", ch.text)
            txn.commit()

    db.checkpoint("truncate")
    ingest_s = time.perf_counter() - t0
    disk_mib = db_disk_bytes(db_path) / (1024.0 * 1024.0)

    # 1. Multi-hop Session -> Message -> Chunk filtered walk (100 queries, metadata only)
    hop_samples: list[float] = []
    q_cypher = (
        "MATCH (s:Session)-[:HAS_MESSAGE]->(m:Message) "
        "WHERE id(s) = $sid AND m.salience >= 50 "
        "RETURN m.qid, m.role, m.salience"
    )
    for i in range(min(100, len(session_ids))):
        sid = session_ids[(i * 13) % len(session_ids)]
        qt0 = time.perf_counter()
        res = db.query(q_cypher, parameters={"sid": sid})
        _ = len(res)
        hop_samples.append((time.perf_counter() - qt0) * 1000.0)

    # 2. Real LongMemEval BM25 + text hydration (50 queries, top-15)
    fts_samples: list[float] = []
    fts_expr = "text(n.searchText)" if use_spans else "n.searchText"
    # Use COALESCE-safe hydration: spans < 256B stay inline strings, >= 256B are Spans
    for i in range(min(50, max(1, len(queries)))):
        qstr = sanitize_fts_query(queries[i % len(queries)])
        qt0 = time.perf_counter()
        hits = db.fts_search("QuipuSearchable", "searchText", qstr, limit=15)
        with db.read() as rtxn:
            for h in hits:
                val = rtxn.get_property(h.node_id, "searchText")
                if isinstance(val, Span):
                    _ = db.read_span_text(val)
        fts_samples.append((time.perf_counter() - qt0) * 1000.0)
    _ = fts_expr

    # 3. 2,000 salience / accessCount reinforcement updates with 4 open snapshot readers
    with ExitStack() as stack:
        readers = [stack.enter_context(db.read()) for _ in range(4)]
        for r in readers:
            _ = r.get_property(message_ids[0], "salience")
        ut0 = time.perf_counter()
        with db.write() as wtxn:
            for u in range(min(2000, len(message_ids))):
                mid = message_ids[(u * 17) % len(message_ids)]
                wtxn.set_property(mid, "accessCount", 2)
            wtxn.commit()
        upd_ms = (time.perf_counter() - ut0) * 1000.0

    # 4. 16-way speculative metathinking CoW `fork()` sandboxes (+10 Hypothesis writes each)
    ft0 = time.perf_counter()
    branches = [db.fork() for _ in range(16)]
    for b_idx, br in enumerate(branches):
        with br.write() as btxn:
            for h in range(10):
                hnid = btxn.create_node(
                    labels=["Hypothesis", "QuipuNode"],
                    properties={
                        "qid": f"q_hyp_{b_idx}_{h}",
                        "quipuLabel": "Hypothesis",
                        "confidence": 85,
                    },
                ).id
                btxn.create_edge(hnid, message_ids[h % len(message_ids)], "EVIDENCED_BY")
            btxn.commit()
    fork16_ms = (time.perf_counter() - ft0) * 1000.0
    for br in branches:
        br.close()

    db.close()
    return {
        "disk_mib": disk_mib,
        "ingest_s": ingest_s,
        "hop_p50": pct(hop_samples, 0.50),
        "hop_p95": pct(hop_samples, 0.95),
        "fts_p50": pct(fts_samples, 0.50),
        "fts_p95": pct(fts_samples, 0.95),
        "upd_4rdr_ms": upd_ms,
        "fork16_ms": fork16_ms,
    }


def run_sqlite_baseline(
    db_path: Path, sessions: list[TraceSession], queries: list[str]
) -> dict[str, float]:
    t0 = time.perf_counter()
    conn = sqlite3.connect(str(db_path), isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute("PRAGMA cache_size = -32768;")
    conn.executescript(
        """
        CREATE TABLE nodes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            qid TEXT NOT NULL,
            label TEXT NOT NULL,
            parent_id INTEGER,
            role TEXT,
            salience INTEGER DEFAULT 0,
            access_count INTEGER DEFAULT 1,
            system_prompt TEXT,
            props_json TEXT NOT NULL,
            search_text TEXT
        );
        CREATE INDEX idx_nodes_parent ON nodes(parent_id, salience);
        CREATE VIRTUAL TABLE nodes_fts USING fts5(search_text, content='nodes', content_rowid='id');
        """
    )

    session_ids: list[int] = []
    message_ids: list[int] = []
    conn.execute("BEGIN IMMEDIATE;")
    for sess in sessions:
        cur = conn.execute(
            "INSERT INTO nodes (qid, label, system_prompt, props_json) VALUES (?, 'Session', ?, ?);",
            (sess.qid, AGENT_SYSTEM_PROMPT, sess.session_props_json),
        )
        sid = int(cur.lastrowid or 0)
        session_ids.append(sid)
        for msg in sess.messages:
            mcur = conn.execute(
                "INSERT INTO nodes (qid, label, parent_id, role, salience, props_json, search_text) "
                "VALUES (?, 'Message', ?, ?, ?, ?, ?);",
                (msg.qid, sid, msg.role, msg.salience, msg.props_json, msg.content),
            )
            mid = int(mcur.lastrowid or 0)
            message_ids.append(mid)
            conn.execute(
                "INSERT INTO nodes_fts(rowid, search_text) VALUES (?, ?);",
                (mid, msg.content),
            )
            for cidx, ch in enumerate(msg.chunks):
                cqid = f"{msg.qid}_ch{cidx}"
                cprops = json.dumps(
                    {"qid": cqid, "parentQid": msg.qid, "chunkIndex": cidx, "content": ch.text},
                    ensure_ascii=False,
                )
                ccur = conn.execute(
                    "INSERT INTO nodes (qid, label, parent_id, salience, props_json, search_text) "
                    "VALUES (?, 'Chunk', ?, ?, ?, ?);",
                    (cqid, mid, msg.salience, cprops, ch.text),
                )
                cid = int(ccur.lastrowid or 0)
                conn.execute(
                    "INSERT INTO nodes_fts(rowid, search_text) VALUES (?, ?);",
                    (cid, ch.text),
                )
    conn.execute("COMMIT;")
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    ingest_s = time.perf_counter() - t0
    disk_mib = db_disk_bytes(db_path) / (1024.0 * 1024.0)

    hop_samples: list[float] = []
    for i in range(min(100, len(session_ids))):
        sid = session_ids[(i * 13) % len(session_ids)]
        qt0 = time.perf_counter()
        rows = conn.execute(
            "SELECT qid, role, salience FROM nodes WHERE parent_id = ? AND salience >= 50;",
            (sid,),
        ).fetchall()
        _ = len(rows)
        hop_samples.append((time.perf_counter() - qt0) * 1000.0)

    fts_samples: list[float] = []
    for i in range(min(50, max(1, len(queries)))):
        words = sanitize_fts_query(queries[i % len(queries)]).split()
        fts_q = " OR ".join(words)
        qt0 = time.perf_counter()
        rows = conn.execute(
            "SELECT n.qid, n.search_text FROM nodes_fts f "
            "JOIN nodes n ON n.id = f.rowid WHERE nodes_fts MATCH ? LIMIT 15;",
            (fts_q,),
        ).fetchall()
        _ = len(rows)
        fts_samples.append((time.perf_counter() - qt0) * 1000.0)

    readers = [sqlite3.connect(str(db_path), isolation_level=None) for _ in range(4)]
    for r in readers:
        r.execute("BEGIN;")
        r.execute("SELECT salience FROM nodes WHERE id = 1;").fetchall()
    ut0 = time.perf_counter()
    conn.execute("BEGIN IMMEDIATE;")
    for u in range(min(2000, len(message_ids))):
        mid = message_ids[(u * 17) % len(message_ids)]
        conn.execute("UPDATE nodes SET access_count = 2 WHERE id = ?;", (mid,))
    conn.execute("COMMIT;")
    upd_ms = (time.perf_counter() - ut0) * 1000.0
    for r in readers:
        r.execute("ROLLBACK;")
        r.close()

    # 16-way isolated branch via SQLite backup() API
    ft0 = time.perf_counter()
    bpaths: list[Path] = []
    bconns: list[sqlite3.Connection] = []
    for b_idx in range(16):
        bp = db_path.parent / f"sq_branch_{b_idx}.db"
        bpaths.append(bp)
        bc = sqlite3.connect(str(bp), isolation_level=None)
        conn.backup(bc)
        bc.execute("BEGIN IMMEDIATE;")
        for h in range(10):
            bc.execute(
                "INSERT INTO nodes (qid, label, parent_id, props_json) VALUES (?, 'Hypothesis', ?, '{}');",
                (f"q_hyp_{b_idx}_{h}", message_ids[h % len(message_ids)]),
            )
        bc.execute("COMMIT;")
        bconns.append(bc)
    fork16_ms = (time.perf_counter() - ft0) * 1000.0
    for bc, bp in zip(bconns, bpaths):
        bc.close()
        for suf in ("", "-wal", "-shm"):
            Path(str(bp) + suf).unlink(missing_ok=True)

    conn.close()
    return {
        "disk_mib": disk_mib,
        "ingest_s": ingest_s,
        "hop_p50": pct(hop_samples, 0.50),
        "hop_p95": pct(hop_samples, 0.95),
        "fts_p50": pct(fts_samples, 0.50),
        "fts_p95": pct(fts_samples, 0.95),
        "upd_4rdr_ms": upd_ms,
        "fork16_ms": fork16_ms,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-sessions", type=int, default=600)
    args = ap.parse_args()

    sessions, queries, source_desc = load_longmemeval_corpus(DEFAULT_SPLITS, args.max_sessions)
    total_msgs = sum(len(s.messages) for s in sessions)
    total_chunks = sum(len(m.chunks) for s in sessions for m in s.messages)
    logical_bytes = sum(
        len(s.session_props_json.encode("utf-8"))
        + len(AGENT_SYSTEM_PROMPT.encode("utf-8"))
        + sum(
            len(m.props_json.encode("utf-8"))
            + len(m.content_utf8)
            + sum(len(ch.text.encode("utf-8")) * 2 for ch in m.chunks)
            for m in s.messages
        )
        for s in sessions
    )

    print("=" * 104)
    print("EXPERIMENT E6: Production Agent-Memory Schema on Real LongMemEval Multi-Session Dialogues")
    print("=" * 104)
    print(f"  Corpus source            : {source_desc}")
    print(
        f"  Loaded graph entities    : {len(sessions)} Sessions | {total_msgs} Messages | "
        f"{total_chunks} Overlapping Chunks ({len(sessions) + total_msgs + total_chunks} nodes)"
    )
    print(f"  Logical stored text      : {logical_bytes / (1024.0 * 1024.0):.2f} MiB | Queries: {len(queries)}")

    with tempfile.TemporaryDirectory(prefix="atc27_longmemeval_") as tmp:
        tdir = Path(tmp)
        inline_res = run_lattice_variant(tdir / "legacy_inline.ltdb", sessions, queries, False)
        span_res = run_lattice_variant(tdir / "span_blobs.ltdb", sessions, queries, True)
        sqlite_res = run_sqlite_baseline(tdir / "sqlite_mem.db", sessions, queries)

    print("\n  Engine / Storage Design          | Disk MiB | Ingest(s) | Session Walk p95 | BM25+Text p95 | 2k Upd(4rdr) | 16x Fork+10w")
    print("  ---------------------------------+----------+-----------+------------------+---------------+--------------+-------------")
    for label, r in [
        ("Legacy Inline Graph (< v0.25)", inline_res),
        ("SQLite 3 Agent Store (WAL+FTS5)", sqlite_res),
        ("Span + BLOBS + subspan (v0.25)", span_res),
    ]:
        print(
            f"  {label:<32} | {r['disk_mib']:8.2f} | {r['ingest_s']:8.2f}s | "
            f"{r['hop_p50']:5.2f}/{r['hop_p95']:6.2f} ms | "
            f"{r['fts_p50']:4.2f}/{r['fts_p95']:5.2f} ms | "
            f"{r['upd_4rdr_ms']:9.2f} ms | {r['fork16_ms']:9.2f} ms"
        )

    print(
        f"\n  [Summary] Span + BLOBS shrinks on-disk agent memory "
        f"{inline_res['disk_mib'] / span_res['disk_mib']:.2f}x vs Legacy Inline "
        f"({sqlite_res['disk_mib'] / span_res['disk_mib']:.2f}x vs SQLite+FTS5), "
        f"accelerates 4-reader salience updates {inline_res['upd_4rdr_ms'] / span_res['upd_4rdr_ms']:.2f}x, "
        f"and spawns 16 writable metathinking branches {sqlite_res['fork16_ms'] / span_res['fork16_ms']:.1f}x "
        f"faster than SQLite backup() ({inline_res['fork16_ms'] / span_res['fork16_ms']:.2f}x faster than Inline)."
    )


if __name__ == "__main__":
    main()
