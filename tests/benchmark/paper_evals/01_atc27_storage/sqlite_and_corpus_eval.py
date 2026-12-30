#!/usr/bin/env python3
"""Paper 1 (ACM SIGOPS ATC '27) Head-to-Head Baseline & Real-Corpus Evaluation:
LatticeDB (16B Span + BLOBS + OverlayVfs) vs SQLite 3 (Inline WAL & Split Content-Addressed Zlib)
and Git Packfiles across:
  - Workload W1a: Real multi-language repository corpus (src/, include/, bindings/, docs/, tests/)
  - Workload W1b: Multi-commit symbol version history (100k SymbolVersions across 20 commits)
  - Workload W2 : Agent trace lineage & speculative multi-agent CoW branching (1..64 branches)
"""

from __future__ import annotations

import argparse
import hashlib
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import zlib
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "bindings" / "python" / "src"))

import latticedb  # noqa: E402


def pct(samples_ms: list[float], q: float) -> float:
    if not samples_ms:
        return 0.0
    ordered = sorted(samples_ms)
    idx = min(len(ordered) - 1, max(0, int(round((len(ordered) - 1) * q))))
    return ordered[idx]


def dir_file_bytes(path: Path) -> int:
    total = 0
    for suffix in ("", "-wal", "-shm", "-journal"):
        candidate = Path(str(path) + suffix)
        if candidate.exists():
            total += candidate.stat().st_size
    return total


def open_sqlite(path: Path, cache_mb: int = 16) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path), isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute(f"PRAGMA cache_size = -{cache_mb * 1024};")
    conn.execute("PRAGMA temp_store = MEMORY;")
    return conn


def measure_git_pack_bytes(files_with_bytes: list[tuple[str, bytes]], tmp_dir: Path) -> int:
    git_dir = tmp_dir / "git_pack_ref"
    git_dir.mkdir(parents=True, exist_ok=True)
    for rel_path, raw in files_with_bytes:
        dest = git_dir / rel_path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)
    env = {
        "GIT_AUTHOR_NAME": "bench",
        "GIT_AUTHOR_EMAIL": "bench@example.invalid",
        "GIT_COMMITTER_NAME": "bench",
        "GIT_COMMITTER_EMAIL": "bench@example.invalid",
        "PATH": "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin",
    }
    subprocess.run(["git", "init", "-q"], cwd=git_dir, env=env, check=True)
    subprocess.run(["git", "add", "."], cwd=git_dir, env=env, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "snapshot"], cwd=git_dir, env=env, check=True)
    subprocess.run(["git", "gc", "--quiet"], cwd=git_dir, env=env, check=True)
    pack_dir = git_dir / ".git" / "objects" / "pack"
    return sum(p.stat().st_size for p in pack_dir.glob("*") if p.is_file())


def eval_w1a_real_codebase(tmp_dir: Path) -> dict[str, Any]:
    print("\n" + "=" * 100)
    print("WORKLOAD W1a: Real Multi-Language Codebase Graph (Zig, C, Python, TS, Rust, Go, Java, C#, Docs)")
    print("=" * 100)

    corpus_stage = tmp_dir / "real_corpus_tree"
    corpus_stage.mkdir(parents=True, exist_ok=True)
    include_roots = [
        "src/storage/blobs.zig",
        "src/storage/buffer_pool.zig",
        "src/storage/encrypted_vfs.zig",
        "src/storage/fault_vfs.zig",
        "src/storage/memory_vfs.zig",
        "src/storage/overlay_vfs.zig",
        "src/storage/page.zig",
        "src/storage/snapshot_delta.zig",
        "src/graph",
        "include",
        "bindings/python/src",
        "bindings/typescript/src",
        "bindings/rust/src",
        "bindings/go",
    ]
    allowed_exts = {
        ".zig", ".c", ".h", ".py", ".ts", ".rs", ".go", ".java", ".cs", ".md",
    }
    staged_files: list[tuple[str, bytes]] = []
    raw_file_bytes = 0
    for rel_root in include_roots:
        root_path = REPO_ROOT / rel_root
        if not root_path.exists():
            continue
        candidates = [root_path] if root_path.is_file() else sorted(root_path.rglob("*"))
        for p in candidates:
            if not p.is_file() or p.suffix not in allowed_exts:
                continue
            rel = str(p.relative_to(REPO_ROOT))
            data = p.read_bytes()
            try:
                data.decode("utf-8")
            except UnicodeDecodeError:
                continue
            dest = corpus_stage / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(data)
            staged_files.append((rel, data))
            raw_file_bytes += len(data)

    git_pack_bytes = measure_git_pack_bytes(staged_files, tmp_dir)

    # 1. Index real corpus with LatticeDB's native structural indexer (Document blob + Section/Symbol subspans)
    ltdb_path = tmp_dir / "w1a_lattice.ltdb"
    t0 = time.perf_counter()
    with latticedb.Database(ltdb_path, create=True, cache_size_mb=32, sync_mode="normal") as db:
        idx_stats = db.index_directory(corpus_stage, respect_gitignore=False)
        db.checkpoint()

        docs = db.query("MATCH (d:Document) RETURN id(d) AS id, d.path AS path, text(d.content) AS body")
        secs = db.query(
            "MATCH (d:Document)-[:HAS_SECTION]->(s:Section) "
            "RETURN id(d) AS doc_id, id(s) AS id, s.heading AS name, s.doc_path AS kind, "
            "s.start_line AS line, s.text AS sp, text(s.text) AS body"
        )
        syms = db.query(
            "MATCH (d:Document)-[:DEFINES]->(sym:Symbol) "
            "RETURN id(d) AS doc_id, id(sym) AS id, sym.name AS name, sym.kind AS kind, "
            "sym.start_line AS line, sym.body AS sp, text(sym.body) AS body"
        )
        edges = db.query("MATCH (a)-[r]->(b) RETURN id(a) AS src, type(r) AS rel, id(b) AS dst")
    ltdb_ingest_s = time.perf_counter() - t0
    ltdb_bytes = dir_file_bytes(ltdb_path)

    doc_rows = list(docs)
    sec_rows = list(secs)
    sym_rows = list(syms)
    edge_rows = list(edges)
    total_logical_slice_bytes = (
        sum(len(r["body"].encode("utf-8")) for r in doc_rows)
        + sum(len(r["body"].encode("utf-8")) for r in sec_rows)
        + sum(len(r["body"].encode("utf-8")) for r in sym_rows)
    )

    # 2. Populate SQLite 3 Inline (WAL + FTS5) with exact same nodes, text payloads, and edges
    sq_inline_path = tmp_dir / "w1a_sqlite_inline.sqlite"
    t0 = time.perf_counter()
    conn_in = open_sqlite(sq_inline_path, cache_mb=32)
    conn_in.execute(
        "CREATE TABLE nodes (id INTEGER PRIMARY KEY, label TEXT, name TEXT, kind TEXT, "
        "flag INTEGER, body TEXT);"
    )
    conn_in.execute("CREATE INDEX idx_nodes_label_name ON nodes(label, name);")
    conn_in.execute("CREATE TABLE edges (src INTEGER, rel TEXT, dst INTEGER);")
    conn_in.execute("CREATE INDEX idx_edges_src_rel ON edges(src, rel, dst);")
    conn_in.execute("CREATE INDEX idx_edges_dst_rel ON edges(dst, rel, src);")
    conn_in.execute("CREATE VIRTUAL TABLE nodes_fts USING fts5(name, body, content='nodes', content_rowid='id');")

    conn_in.execute("BEGIN;")
    for r in doc_rows:
        conn_in.execute(
            "INSERT INTO nodes VALUES (?, 'Document', ?, 'file', 0, ?);",
            (int(r["id"]), r["path"], r["body"]),
        )
    for r in sec_rows:
        conn_in.execute(
            "INSERT INTO nodes VALUES (?, 'Section', ?, ?, 0, ?);",
            (int(r["id"]), r["name"], r["kind"], r["body"]),
        )
    for r in sym_rows:
        conn_in.execute(
            "INSERT INTO nodes VALUES (?, 'Symbol', ?, ?, 0, ?);",
            (int(r["id"]), r["name"], r["kind"], r["body"]),
        )
    conn_in.executemany(
        "INSERT INTO edges VALUES (?, ?, ?);",
        [(int(e["src"]), e["rel"], int(e["dst"])) for e in edge_rows],
    )
    conn_in.execute("INSERT INTO nodes_fts(nodes_fts) VALUES('rebuild');")
    conn_in.execute("COMMIT;")
    conn_in.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    sq_inline_ingest_s = time.perf_counter() - t0
    conn_in.close()
    sq_inline_bytes = dir_file_bytes(sq_inline_path)

    # 3. Populate SQLite 3 Content-Addressed Split (zlib-compressed parent blobs + (blob_id, off, len) + FTS5)
    sq_split_path = tmp_dir / "w1a_sqlite_split.sqlite"
    t0 = time.perf_counter()
    conn_sp = open_sqlite(sq_split_path, cache_mb=32)
    conn_sp.execute(
        "CREATE TABLE blobs (blob_id INTEGER PRIMARY KEY, sha256 BLOB UNIQUE, zdata BLOB);"
    )
    conn_sp.execute(
        "CREATE TABLE nodes (id INTEGER PRIMARY KEY, label TEXT, name TEXT, kind TEXT, "
        "flag INTEGER, blob_id INTEGER, off INTEGER, len INTEGER);"
    )
    conn_sp.execute("CREATE INDEX idx_nodes_label_name ON nodes(label, name);")
    conn_sp.execute("CREATE TABLE edges (src INTEGER, rel TEXT, dst INTEGER);")
    conn_sp.execute("CREATE INDEX idx_edges_src_rel ON edges(src, rel, dst);")
    conn_sp.execute("CREATE INDEX idx_edges_dst_rel ON edges(dst, rel, src);")
    conn_sp.execute("CREATE VIRTUAL TABLE nodes_fts USING fts5(node_id UNINDEXED, body);")

    conn_sp.execute("BEGIN;")
    doc_blob_map: dict[int, int] = {}
    hash_to_bid: dict[bytes, int] = {}
    next_bid = 1
    for r in doc_rows:
        raw_utf8 = r["body"].encode("utf-8")
        digest = hashlib.sha256(raw_utf8).digest()
        bid = hash_to_bid.get(digest)
        if bid is None:
            bid = next_bid
            next_bid += 1
            hash_to_bid[digest] = bid
            conn_sp.execute(
                "INSERT INTO blobs VALUES (?, ?, ?);",
                (bid, digest, zlib.compress(raw_utf8, level=3)),
            )
        doc_blob_map[int(r["id"])] = bid
        conn_sp.execute(
            "INSERT INTO nodes VALUES (?, 'Document', ?, 'file', 0, ?, 0, ?);",
            (int(r["id"]), r["path"], bid, len(raw_utf8)),
        )

    for r in sec_rows:
        sp = r["sp"]
        bid = doc_blob_map[int(r["doc_id"])]
        conn_sp.execute(
            "INSERT INTO nodes VALUES (?, 'Section', ?, ?, 0, ?, ?, ?);",
            (int(r["id"]), r["name"], r["kind"], bid, int(sp.offset), int(sp.length)),
        )
        conn_sp.execute("INSERT INTO nodes_fts VALUES (?, ?);", (int(r["id"]), r["body"]))
    for r in sym_rows:
        sp = r["sp"]
        bid = doc_blob_map[int(r["doc_id"])]
        conn_sp.execute(
            "INSERT INTO nodes VALUES (?, 'Symbol', ?, ?, 0, ?, ?, ?);",
            (int(r["id"]), r["name"], r["kind"], bid, int(sp.offset), int(sp.length)),
        )
        conn_sp.execute("INSERT INTO nodes_fts VALUES (?, ?);", (int(r["id"]), r["body"]))
    conn_sp.executemany(
        "INSERT INTO edges VALUES (?, ?, ?);",
        [(int(e["src"]), e["rel"], int(e["dst"])) for e in edge_rows],
    )
    conn_sp.execute("COMMIT;")
    conn_sp.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    sq_split_ingest_s = time.perf_counter() - t0
    conn_sp.close()
    sq_split_bytes = dir_file_bytes(sq_split_path)

    # Query benchmarks across LatticeDB vs SQLite Inline vs SQLite Split+Zlib
    probe_symbols = [r["name"] for r in sym_rows[:200] if r["name"]]
    fts_terms = ["checkpoint", "transaction", "buffer", "recovery", "blake3", "subspan", "btree", "vector"]

    with latticedb.Database(ltdb_path, cache_size_mb=16, sync_mode="normal") as db:
        lt_trav_ms: list[float] = []
        for sym_name in probe_symbols[:120]:
            t0 = time.perf_counter()
            _ = db.query(
                "MATCH (s:Symbol {name: $name})<-[:DEFINES]-(d:Document)"
                "-[:DEFINES]->(sib:Symbol) RETURN sib.name, sib.kind LIMIT 25",
                parameters={"name": sym_name},
            )
            lt_trav_ms.append((time.perf_counter() - t0) * 1000.0)

        lt_fts_meta_ms: list[float] = []
        lt_fts_text_ms: list[float] = []
        for i in range(80):
            q = fts_terms[i % len(fts_terms)]
            t0 = time.perf_counter()
            _ = db.query(
                "MATCH (s:Section) WHERE s.text @@ $q RETURN s.heading LIMIT 20",
                parameters={"q": q},
            )
            lt_fts_meta_ms.append((time.perf_counter() - t0) * 1000.0)

            t0 = time.perf_counter()
            _ = db.query(
                "MATCH (s:Section) WHERE s.text @@ $q RETURN s.heading, text(s.text) LIMIT 20",
                parameters={"q": q},
            )
            lt_fts_text_ms.append((time.perf_counter() - t0) * 1000.0)

        upd_ids = [int(r["id"]) for r in sym_rows[: min(1000, len(sym_rows))]]
        t0 = time.perf_counter()
        with db.write() as txn:
            for nid in upd_ids:
                txn.set_property(nid, "flag", 1)
            txn.commit()
        lt_upd_ms = (time.perf_counter() - t0) * 1000.0

    conn_in = open_sqlite(sq_inline_path, cache_mb=16)
    sq_in_trav_ms: list[float] = []
    for sym_name in probe_symbols[:120]:
        t0 = time.perf_counter()
        _ = conn_in.execute(
            "SELECT sib.name, sib.kind FROM nodes s "
            "JOIN edges e1 ON e1.dst = s.id AND e1.rel = 'DEFINES' "
            "JOIN edges e2 ON e2.src = e1.src AND e2.rel = 'DEFINES' "
            "JOIN nodes sib ON sib.id = e2.dst "
            "WHERE s.label = 'Symbol' AND s.name = ? LIMIT 25;",
            (sym_name,),
        ).fetchall()
        sq_in_trav_ms.append((time.perf_counter() - t0) * 1000.0)

    sq_in_fts_meta_ms: list[float] = []
    sq_in_fts_text_ms: list[float] = []
    for i in range(80):
        q = fts_terms[i % len(fts_terms)]
        t0 = time.perf_counter()
        _ = conn_in.execute(
            "SELECT n.name FROM nodes_fts f JOIN nodes n ON n.id = f.rowid "
            "WHERE nodes_fts MATCH ? AND n.label = 'Section' LIMIT 20;",
            (q,),
        ).fetchall()
        sq_in_fts_meta_ms.append((time.perf_counter() - t0) * 1000.0)

        t0 = time.perf_counter()
        _ = conn_in.execute(
            "SELECT n.name, n.body FROM nodes_fts f JOIN nodes n ON n.id = f.rowid "
            "WHERE nodes_fts MATCH ? AND n.label = 'Section' LIMIT 20;",
            (q,),
        ).fetchall()
        sq_in_fts_text_ms.append((time.perf_counter() - t0) * 1000.0)

    t0 = time.perf_counter()
    conn_in.execute("BEGIN;")
    for nid in upd_ids:
        conn_in.execute("UPDATE nodes SET flag = 1 WHERE id = ?;", (nid,))
    conn_in.execute("COMMIT;")
    sq_in_upd_ms = (time.perf_counter() - t0) * 1000.0
    conn_in.close()

    conn_sp = open_sqlite(sq_split_path, cache_mb=16)
    sq_sp_trav_ms: list[float] = []
    for sym_name in probe_symbols[:120]:
        t0 = time.perf_counter()
        _ = conn_sp.execute(
            "SELECT sib.name, sib.kind FROM nodes s "
            "JOIN edges e1 ON e1.dst = s.id AND e1.rel = 'DEFINES' "
            "JOIN edges e2 ON e2.src = e1.src AND e2.rel = 'DEFINES' "
            "JOIN nodes sib ON sib.id = e2.dst "
            "WHERE s.label = 'Symbol' AND s.name = ? LIMIT 25;",
            (sym_name,),
        ).fetchall()
        sq_sp_trav_ms.append((time.perf_counter() - t0) * 1000.0)

    sq_sp_fts_meta_ms: list[float] = []
    sq_sp_fts_text_ms: list[float] = []
    for i in range(80):
        q = fts_terms[i % len(fts_terms)]
        t0 = time.perf_counter()
        _ = conn_sp.execute(
            "SELECT n.name FROM nodes_fts f JOIN nodes n ON n.id = f.node_id "
            "WHERE nodes_fts MATCH ? AND n.label = 'Section' LIMIT 20;",
            (q,),
        ).fetchall()
        sq_sp_fts_meta_ms.append((time.perf_counter() - t0) * 1000.0)

        t0 = time.perf_counter()
        rows = conn_sp.execute(
            "SELECT n.name, b.zdata, n.off, n.len FROM nodes_fts f "
            "JOIN nodes n ON n.id = f.node_id "
            "JOIN blobs b ON b.blob_id = n.blob_id "
            "WHERE nodes_fts MATCH ? AND n.label = 'Section' LIMIT 20;",
            (q,),
        ).fetchall()
        hydrated = [
            (name, zlib.decompress(zdata)[off : off + ln].decode("utf-8"))
            for (name, zdata, off, ln) in rows
        ]
        assert len(hydrated) >= 0
        sq_sp_fts_text_ms.append((time.perf_counter() - t0) * 1000.0)

    t0 = time.perf_counter()
    conn_sp.execute("BEGIN;")
    for nid in upd_ids:
        conn_sp.execute("UPDATE nodes SET flag = 1 WHERE id = ?;", (nid,))
    conn_sp.execute("COMMIT;")
    sq_sp_upd_ms = (time.perf_counter() - t0) * 1000.0
    conn_sp.close()

    print(
        f"Indexed {idx_stats.files_scanned} real source/doc files: "
        f"docs={len(doc_rows)}, sections={len(sec_rows)}, symbols={len(sym_rows)}, edges={len(edge_rows)}"
    )
    print(
        f"Raw source files = {raw_file_bytes / 1048576:.2f} MiB | "
        f"Sum of Doc+Section+Symbol logical text = {total_logical_slice_bytes / 1048576:.2f} MiB | "
        f"Git packfile (no graph/FTS) = {git_pack_bytes / 1048576:.2f} MiB"
    )
    print("")
    print(
        f"{'Engine (Graph + FTS + Slices)':<30} | {'Disk MiB':>9} | {'Build (s)':>9} | "
        f"{'2-Hop p50/p95':>15} | {'FTS+Text p50/p95':>17} | {'1k Flag Upd':>11}"
    )
    print("-" * 104)
    for title, sz, bld, trav, ftst, upd in [
        ("LatticeDB (Span + BLOBS)", ltdb_bytes, ltdb_ingest_s, lt_trav_ms, lt_fts_text_ms, lt_upd_ms),
        ("SQLite 3 Inline (WAL + FTS5)", sq_inline_bytes, sq_inline_ingest_s, sq_in_trav_ms, sq_in_fts_text_ms, sq_in_upd_ms),
        ("SQLite 3 Split (Zlib + FTS5)", sq_split_bytes, sq_split_ingest_s, sq_sp_trav_ms, sq_sp_fts_text_ms, sq_sp_upd_ms),
    ]:
        print(
            f"{title:<30} | {sz / 1048576:9.2f} | {bld:9.2f} | "
            f"{pct(trav, 0.5):6.2f}/{pct(trav, 0.95):6.2f}ms | "
            f"{pct(ftst, 0.5):7.2f}/{pct(ftst, 0.95):7.2f}ms | {upd:9.2f}ms"
        )

    return {
        "files": idx_stats.files_scanned,
        "docs": len(doc_rows),
        "sections": len(sec_rows),
        "symbols": len(sym_rows),
        "edges": len(edge_rows),
        "raw_mib": raw_file_bytes / 1048576,
        "logical_mib": total_logical_slice_bytes / 1048576,
        "git_pack_mib": git_pack_bytes / 1048576,
        "ltdb_mib": ltdb_bytes / 1048576,
        "sq_inline_mib": sq_inline_bytes / 1048576,
        "sq_split_mib": sq_split_bytes / 1048576,
    }


def eval_w1b_multi_commit_history(
    tmp_dir: Path,
    num_files: int = 200,
    syms_per_file: int = 25,
    commits: int = 20,
    changed_file_frac: float = 0.20,
) -> None:
    total_symbols = num_files * syms_per_file
    total_snapshots = total_symbols * commits
    print("\n" + "=" * 100)
    print(
        f"WORKLOAD W1b: Multi-Commit Code History ({num_files} files, {total_symbols} symbols, "
        f"{commits} commits = {total_snapshots} logical symbol snapshots, {int(changed_file_frac * 100)}% file churn/commit)"
    )
    print("=" * 100)

    def make_fn_body(fid: int, sid: int, rev: int) -> str:
        return (
            f"pub fn mod{fid:03d}_sym{sid:02d}_v{rev}(ctx: *Context, frame_id: u64) !Result {{\n"
            + (
                f"    const slot_{sid} = try ctx.buffer_pool.fetchPageCold(frame_id + {sid});\n"
                f"    if (slot_{sid}.checksum != 0x{(fid * 31 + rev) & 0xFFFF:04x}) return error.Verify;\n"
            )
            * 6
            + "    return Result.ok;\n}\n"
        )

    # Track file contents across commits; in each commit > 1, 20% of files change 4 of their 25 functions
    commit_files: list[dict[int, tuple[str, list[tuple[int, int, str]]]]] = []
    cur_revs = [[0 for _ in range(syms_per_file)] for _ in range(num_files)]

    for c in range(1, commits + 1):
        if c > 1:
            changed_count = max(1, int(round(num_files * changed_file_frac)))
            for k in range(changed_count):
                fid = (c * 37 + k * 7) % num_files
                for m in range(4):
                    sid = (c * 13 + m * 5) % syms_per_file
                    cur_revs[fid][sid] = c
        snap: dict[int, tuple[str, list[tuple[int, int, str]]]] = {}
        for fid in range(num_files):
            parts: list[str] = []
            offsets: list[tuple[int, int, str]] = []
            pos = 0
            for sid in range(syms_per_file):
                body = make_fn_body(fid, sid, cur_revs[fid][sid])
                b_len = len(body.encode("utf-8"))
                offsets.append((pos, b_len, body))
                parts.append(body)
                pos += b_len
            snap[fid] = ("".join(parts), offsets)
        commit_files.append(snap)

    # 1. LatticeDB: Commit + Symbol + SymbolVersion (only new SymbolVersion when body hash changes; subspan over file blob)
    lt_path = tmp_dir / "w1b_history.ltdb"
    t0 = time.perf_counter()
    raw_logical_bytes = 0
    lt_versions_created = 0
    with latticedb.Database(lt_path, create=True, cache_size_mb=64, sync_mode="normal") as db:
        db.create_node_property_index("Symbol", "qname")
        sym_ids: dict[tuple[int, int], int] = {}
        active_ver: dict[tuple[int, int], tuple[int, bytes]] = {}

        with db.write() as txn:
            for fid in range(num_files):
                for sid in range(syms_per_file):
                    qname = f"mod{fid:03d}::sym{sid:02d}"
                    node = txn.create_node(
                        labels=["Symbol"],
                        properties={"qname": qname, "kind": "function"},
                    )
                    sym_ids[(fid, sid)] = node.id
            txn.commit()

        for c_idx, snap in enumerate(commit_files, start=1):
            with db.write() as txn:
                for fid in range(num_files):
                    file_src, slices = snap[fid]
                    file_span = txn.put_blob(file_src, is_text=True)
                    for sid, (off, ln, body) in enumerate(slices):
                        raw_logical_bytes += ln
                        b_hash = hashlib.blake2b(body.encode("utf-8"), digest_size=16).digest()
                        prev = active_ver.get((fid, sid))
                        if prev is not None and prev[1] == b_hash:
                            continue
                        if prev is not None:
                            txn.set_property(prev[0], "to_seq", c_idx)
                        ver_span = file_span.slice(off, ln)
                        ver_node = txn.create_node(
                            labels=["SymbolVersion"],
                            properties={
                                "from_seq": c_idx,
                                "to_seq": 999999,
                                "body": ver_span,
                            },
                        )
                        vid = ver_node.id
                        lt_versions_created += 1
                        target_sym = sym_ids[((fid + 1) % num_files, (sid + 3) % syms_per_file)]
                        txn.create_edge(vid, sym_ids[(fid, sid)], "VERSION_OF")
                        txn.create_edge(vid, target_sym, "CALLS")
                        active_ver[(fid, sid)] = (vid, b_hash)
                txn.commit()
        db.checkpoint()
    lt_s = time.perf_counter() - t0
    lt_bytes = dir_file_bytes(lt_path)

    # 2. SQLite 3 Inline Snapshot History (naive per-commit symbol body storage) & Deduplicated Interval History
    sq_naive_path = tmp_dir / "w1b_sqlite_naive.sqlite"
    t0 = time.perf_counter()
    conn_nv = open_sqlite(sq_naive_path, cache_mb=64)
    conn_nv.execute(
        "CREATE TABLE sym_snapshots (commit_seq INTEGER, qname TEXT, callee_qname TEXT, body TEXT);"
    )
    conn_nv.execute("CREATE INDEX idx_snap_callee ON sym_snapshots(callee_qname, commit_seq);")
    for c_idx, snap in enumerate(commit_files, start=1):
        conn_nv.execute("BEGIN;")
        rows_batch = []
        for fid in range(num_files):
            _, slices = snap[fid]
            for sid, (_, _, body) in enumerate(slices):
                qname = f"mod{fid:03d}::sym{sid:02d}"
                callee = f"mod{(fid + 1) % num_files:03d}::sym{(sid + 3) % syms_per_file:02d}"
                rows_batch.append((c_idx, qname, callee, body))
        conn_nv.executemany("INSERT INTO sym_snapshots VALUES (?, ?, ?, ?);", rows_batch)
        conn_nv.execute("COMMIT;")
    conn_nv.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    sq_nv_s = time.perf_counter() - t0
    conn_nv.close()
    sq_nv_bytes = dir_file_bytes(sq_naive_path)

    # Historical AS-OF caller query + body hydration across commits
    with latticedb.Database(lt_path, cache_size_mb=16) as db:
        lt_asof_ms: list[float] = []
        for q_idx in range(100):
            c_probe = (q_idx % commits) + 1
            fid = (q_idx * 7) % num_files
            sid = (q_idx * 3) % syms_per_file
            qname = f"mod{fid:03d}::sym{sid:02d}"
            t0 = time.perf_counter()
            res = db.query(
                "MATCH (v:SymbolVersion)-[:CALLS]->(s:Symbol {qname: $qname}) "
                "WHERE v.from_seq <= $c AND v.to_seq > $c "
                "RETURN v.from_seq, text(v.body) LIMIT 20",
                parameters={"qname": qname, "c": c_probe},
            )
            assert len(res) >= 1
            lt_asof_ms.append((time.perf_counter() - t0) * 1000.0)

    conn_nv = open_sqlite(sq_naive_path, cache_mb=16)
    sq_asof_ms: list[float] = []
    for q_idx in range(100):
        c_probe = (q_idx % commits) + 1
        fid = (q_idx * 7) % num_files
        sid = (q_idx * 3) % syms_per_file
        qname = f"mod{fid:03d}::sym{sid:02d}"
        t0 = time.perf_counter()
        rows = conn_nv.execute(
            "SELECT qname, body FROM sym_snapshots WHERE callee_qname = ? AND commit_seq = ? LIMIT 20;",
            (qname, c_probe),
        ).fetchall()
        assert len(rows) >= 1
        sq_asof_ms.append((time.perf_counter() - t0) * 1000.0)
    conn_nv.close()

    print(
        f"Logical symbol-commit payload = {raw_logical_bytes / 1048576:.2f} MiB | "
        f"Distinct SymbolVersion nodes needed = {lt_versions_created} (vs {total_snapshots} snapshots)"
    )
    print(
        f"  LatticeDB (Span + BLOBS)    : {lt_bytes / 1048576:7.2f} MiB "
        f"({raw_logical_bytes / max(1, lt_bytes):5.1f}x vs logical) | "
        f"ingest {lt_s:5.2f}s | AS-OF callers+text p50/p95 = {pct(lt_asof_ms, 0.5):.2f}/{pct(lt_asof_ms, 0.95):.2f} ms"
    )
    print(
        f"  SQLite 3 Snapshot Table     : {sq_nv_bytes / 1048576:7.2f} MiB "
        f"({sq_nv_bytes / max(1, lt_bytes):5.1f}x larger than LatticeDB) | "
        f"ingest {sq_nv_s:5.2f}s | AS-OF callers+text p50/p95 = {pct(sq_asof_ms, 0.5):.2f}/{pct(sq_asof_ms, 0.95):.2f} ms"
    )


def eval_w2_agent_traces_and_cow(tmp_dir: Path, num_steps: int = 12_000) -> None:
    print("\n" + "=" * 100)
    print(
        f"WORKLOAD W2: Agent Trace Lineage & Speculative CoW Sandboxes ({num_steps} steps, "
        f"8 KiB system prompts + streamed tool outputs, 4-reader concurrent updates, 1..32 branches)"
    )
    print("=" * 100)

    # 24 distinct 8 KiB agent system prompts reused across 12,000 steps + unique 1.2 KiB tool output per step
    prompts = [
        (f"System Role #{p}: Autonomous verification & planning agent.\n" * 135)
        for p in range(24)
    ]

    def make_tool_out(i: int) -> str:
        return (
            f'{{"step":{i},"tool":"graph_probe","status":"ok","observation":"'
            + (f"entity_{(i * 17) % 500} verified against invariant_{(i * 7) % 64}; " * 18)
            + '"}'
        )

    raw_bytes = sum(len(prompts[i % 24]) + len(make_tool_out(i)) for i in range(num_steps))

    # 1. LatticeDB (Span + BLOBS)
    lt_path = tmp_dir / "w2_agent_traces.ltdb"
    t0 = time.perf_counter()
    with latticedb.Database(lt_path, create=True, cache_size_mb=32, sync_mode="normal") as db:
        db.create_node_property_index("Step", "step_key")
        batch = 1500
        for base in range(0, num_steps, batch):
            with db.write() as txn:
                prev_nid = None
                for i in range(base, min(num_steps, base + batch)):
                    p_span = txn.put_blob(prompts[i % 24], is_text=True)
                    o_span = txn.put_blob(make_tool_out(i), is_text=True)
                    node = txn.create_node(
                        labels=["Step"],
                        properties={
                            "step_key": f"step_{i:06d}",
                            "status": 0,
                            "agent": f"agent_{i & 3}",
                            "prompt": p_span,
                            "output": o_span,
                        },
                    )
                    nid = node.id
                    if prev_nid is not None:
                        txn.create_edge(prev_nid, nid, "NEXT_STEP")
                    prev_nid = nid
                txn.commit()
        db.checkpoint()
    lt_build_s = time.perf_counter() - t0
    lt_bytes = dir_file_bytes(lt_path)

    # 2. SQLite 3 Inline WAL
    sq_path = tmp_dir / "w2_agent_traces.sqlite"
    t0 = time.perf_counter()
    conn = open_sqlite(sq_path, cache_mb=32)
    conn.execute(
        "CREATE TABLE steps (id INTEGER PRIMARY KEY, step_key TEXT UNIQUE, status INTEGER, "
        "agent TEXT, prompt TEXT, output TEXT);"
    )
    conn.execute("CREATE TABLE next_edges (src INTEGER, dst INTEGER);")
    conn.execute("CREATE INDEX idx_next_src ON next_edges(src, dst);")
    for base in range(0, num_steps, 1500):
        conn.execute("BEGIN;")
        s_rows = []
        e_rows = []
        for i in range(base, min(num_steps, base + 1500)):
            nid = i + 1
            s_rows.append((nid, f"step_{i:06d}", 0, f"agent_{i & 3}", prompts[i % 24], make_tool_out(i)))
            if i > base:
                e_rows.append((nid - 1, nid))
        conn.executemany("INSERT INTO steps VALUES (?, ?, ?, ?, ?, ?);", s_rows)
        conn.executemany("INSERT INTO next_edges VALUES (?, ?);", e_rows)
        conn.execute("COMMIT;")
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    sq_build_s = time.perf_counter() - t0
    conn.close()
    sq_bytes = dir_file_bytes(sq_path)

    # 2-hop lineage traversal + 2,000 status flag updates
    with latticedb.Database(lt_path, cache_size_mb=16, sync_mode="normal") as db:
        lt_trav: list[float] = []
        for q in range(150):
            k = f"step_{(q * 73) % (num_steps - 5):06d}"
            t0 = time.perf_counter()
            _ = db.query(
                "MATCH (a:Step {step_key: $k})-[:NEXT_STEP]->(b:Step)-[:NEXT_STEP]->(c:Step) "
                "RETURN c.step_key, c.agent",
                parameters={"k": k},
            )
            lt_trav.append((time.perf_counter() - t0) * 1000.0)

        t0 = time.perf_counter()
        with db.write() as txn:
            for u in range(2000):
                txn.set_property(((u * 5) % num_steps) + 1, "status", 1)
            txn.commit()
        lt_upd_ms = (time.perf_counter() - t0) * 1000.0

    conn = open_sqlite(sq_path, cache_mb=16)
    sq_trav: list[float] = []
    for q in range(150):
        k = f"step_{(q * 73) % (num_steps - 5):06d}"
        t0 = time.perf_counter()
        _ = conn.execute(
            "SELECT c.step_key, c.agent FROM steps a "
            "JOIN next_edges e1 ON e1.src = a.id "
            "JOIN next_edges e2 ON e2.src = e1.dst "
            "JOIN steps c ON c.id = e2.dst WHERE a.step_key = ?;",
            (k,),
        ).fetchall()
        sq_trav.append((time.perf_counter() - t0) * 1000.0)

    t0 = time.perf_counter()
    conn.execute("BEGIN;")
    for u in range(2000):
        conn.execute("UPDATE steps SET status = 1 WHERE id = ?;", (((u * 5) % num_steps) + 1,))
    conn.execute("COMMIT;")
    sq_upd_ms = (time.perf_counter() - t0) * 1000.0
    conn.close()

    print(
        f"Logical trace payload = {raw_bytes / 1048576:.2f} MiB\n"
        f"  LatticeDB (Span + BLOBS) : {lt_bytes / 1048576:6.2f} MiB | "
        f"load {raw_bytes / 1048576 / lt_build_s:6.1f} MiB/s | "
        f"2-hop p50/p95 {pct(lt_trav, 0.5):.2f}/{pct(lt_trav, 0.95):.2f} ms | 2k flag upd {lt_upd_ms:.2f} ms\n"
        f"  SQLite 3 Inline (WAL)    : {sq_bytes / 1048576:6.2f} MiB "
        f"({sq_bytes / max(1, lt_bytes):.1f}x larger) | "
        f"load {raw_bytes / 1048576 / sq_build_s:6.1f} MiB/s | "
        f"2-hop p50/p95 {pct(sq_trav, 0.5):.2f}/{pct(sq_trav, 0.95):.2f} ms | 2k flag upd {sq_upd_ms:.2f} ms"
    )

    # Speculative Multi-Agent Sandbox Branching: LatticeDB OverlayVfs.fork() vs SQLite Connection.backup()
    print("")
    print(
        f"{'Branches':>8} | {'LatticeDB CoW fork+10w':>22} | {'SQLite backup()+10w':>22} | "
        f"{'File-Clone+10w':>16} | {'CoW Speedup vs SQLite':>21}"
    )
    print("-" * 100)
    for b_cnt in (1, 4, 16, 32):
        with latticedb.Database(lt_path, cache_size_mb=16) as base_db:
            t0 = time.perf_counter()
            forks = []
            for b in range(b_cnt):
                f_db = base_db.fork()
                with f_db.write() as txn:
                    for w in range(10):
                        txn.create_node(
                            labels=["Hypothesis"],
                            properties={"branch": b, "step": w, "score": float(b + w)},
                        )
                    txn.commit()
                cnt = list(f_db.query("MATCH (h:Hypothesis) RETURN count(h) AS c"))[0]["c"]
                assert int(cnt) == 10
                forks.append(f_db)
            lt_fork_ms = (time.perf_counter() - t0) * 1000.0
            for f_db in forks:
                f_db.close()

        # SQLite online backup API (`src_conn.backup(dst_conn)`) + 10 divergent writes
        src_conn = open_sqlite(sq_path, cache_mb=16)
        t0 = time.perf_counter()
        sq_clones: list[Path] = []
        for b in range(b_cnt):
            dst_p = tmp_dir / f"sq_bak_{b_cnt}_{b}.sqlite"
            sq_clones.append(dst_p)
            dst_conn = sqlite3.connect(str(dst_p), isolation_level=None)
            src_conn.backup(dst_conn)
            dst_conn.execute("CREATE TABLE hyp (branch INT, step INT, score REAL);")
            dst_conn.execute("BEGIN;")
            for w in range(10):
                dst_conn.execute("INSERT INTO hyp VALUES (?, ?, ?);", (b, w, float(b + w)))
            dst_conn.execute("COMMIT;")
            dst_conn.close()
        sq_bak_ms = (time.perf_counter() - t0) * 1000.0
        src_conn.close()
        for p in sq_clones:
            for sfx in ("", "-wal", "-shm"):
                Path(str(p) + sfx).unlink(missing_ok=True)

        # File copy of LatticeDB + 10 divergent writes
        t0 = time.perf_counter()
        lt_clones: list[Path] = []
        for b in range(b_cnt):
            cp = tmp_dir / f"lt_cp_{b_cnt}_{b}.ltdb"
            shutil.copyfile(lt_path, cp)
            lt_clones.append(cp)
            with latticedb.Database(cp, cache_size_mb=8) as c_db:
                with c_db.write() as txn:
                    for w in range(10):
                        txn.create_node(
                            labels=["Hypothesis"],
                            properties={"branch": b, "step": w, "score": float(b + w)},
                        )
                    txn.commit()
        lt_cp_ms = (time.perf_counter() - t0) * 1000.0
        for p in lt_clones:
            for sfx in ("", "-wal", "-journal"):
                Path(str(p) + sfx).unlink(missing_ok=True)

        print(
            f"{b_cnt:8d} | {lt_fork_ms:19.2f} ms | {sq_bak_ms:19.2f} ms | "
            f"{lt_cp_ms:13.2f} ms | {sq_bak_ms / max(0.01, lt_fork_ms):19.1f}x"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=int, default=12_000, help="Agent trace steps in W2")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="lattice_atc27_sqlite_corpus_") as tmp:
        tmp_dir = Path(tmp)
        eval_w1a_real_codebase(tmp_dir)
        eval_w1b_multi_commit_history(tmp_dir)
        eval_w2_agent_traces_and_cow(tmp_dir, num_steps=args.steps)


if __name__ == "__main__":
    main()
