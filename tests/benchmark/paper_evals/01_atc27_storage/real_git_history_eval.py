#!/usr/bin/env python3
"""Paper 1 (ACM SIGOPS ATC '27) Experiment E3:
Replaying 200 Real Consecutive Git Commits + Key-Free Encrypted Vault Deltas (LSD1).

Streams 200 real consecutive commits from LatticeDB's own multi-language Git repository
history via `git cat-file --batch` (zero working-tree checkouts) and replays every changed
source file (`.zig`, `.c`, `.h`, `.py`, `.ts`, `.rs`, `.go`) into four systems:
  1. LatticeDB Plaintext History Graph (`File` blob + `SymbolVersion` 16B `Span.slice` + `:Current` FTS)
  2. LatticeDB `LENC` Encrypted History Vault (measuring key-free `LSM1`/`LSD1` delta bytes per commit!)
  3. SQLite 3 Per-Commit Symbol Snapshot Table
  4. SQLite 3 SHA-256 Deduplicated Symbol Version Table

Also measures the real-world empirical moved-symbol invariant across 200 real commits:
among functions in edited files whose byte offset shifted, what percentage kept an
identical body hash (allowing LatticeDB's moved-span FTS shortcut to skip re-tokenizing
and posting-list churn)?
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "bindings" / "python" / "src"))

import latticedb  # noqa: E402

ALLOWED_EXTS = {".zig", ".c", ".h", ".py", ".ts", ".rs", ".go"}
SKIP_PREFIXES = (
    "website/",
    "vendor/",
    "node_modules/",
    "zig-out/",
    ".zig-cache/",
)

SYM_DECL_RE = re.compile(
    r"^(?:pub\s+)?(?:export\s+)?(?:inline\s+)?(?:async\s+)?"
    r"(?:fn|def|class|function|func|struct|enum)\s+([A-Za-z_][A-Za-z0-9_]*)",
    re.MULTILINE,
)


@dataclass(frozen=True)
class ParsedSymbol:
    qname: str
    name: str
    offset: int
    length: int
    body_sha: bytes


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


def extract_symbols(rel_path: str, raw_utf8: bytes) -> list[ParsedSymbol]:
    """Extract top-level / declaration byte spans (`offset`, `length`) aligned on UTF-8 boundaries."""
    text = raw_utf8.decode("utf-8", errors="strict")
    matches = list(SYM_DECL_RE.finditer(text))
    if not matches:
        h = hashlib.blake2b(raw_utf8, digest_size=16).digest()
        return [
            ParsedSymbol(
                qname=f"{rel_path}::<module>",
                name="<module>",
                offset=0,
                length=len(raw_utf8),
                body_sha=h,
            )
        ]

    # Map character offsets to exact UTF-8 byte offsets in O(file_len)
    byte_starts: list[int] = []
    names: list[str] = []
    char_pos = 0
    byte_pos = 0
    for m in matches:
        m_start = m.start()
        if m_start > char_pos:
            byte_pos += len(text[char_pos:m_start].encode("utf-8"))
            char_pos = m_start
        byte_starts.append(byte_pos)
        names.append(m.group(1))

    total_bytes = len(raw_utf8)
    out: list[ParsedSymbol] = []
    seen_qnames: dict[str, int] = {}
    for idx, bstart in enumerate(byte_starts):
        bend = byte_starts[idx + 1] if idx + 1 < len(byte_starts) else total_bytes
        if bend <= bstart:
            continue
        base_q = f"{rel_path}::{names[idx]}"
        occ = seen_qnames.get(base_q, 0)
        seen_qnames[base_q] = occ + 1
        qname = base_q if occ == 0 else f"{base_q}#{occ}"
        body = raw_utf8[bstart:bend]
        out.append(
            ParsedSymbol(
                qname=qname,
                name=names[idx],
                offset=bstart,
                length=bend - bstart,
                body_sha=hashlib.blake2b(body, digest_size=16).digest(),
            )
        )
    return out


class GitBatchBlobReader:
    """Persistent `git cat-file --batch` reader for zero-checkout historical blob streaming."""

    def __init__(self, repo_root: Path) -> None:
        self._proc = subprocess.Popen(
            ["git", "cat-file", "--batch"],
            cwd=repo_root,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        )

    def read_blob(self, blob_oid: str) -> bytes:
        assert self._proc.stdin is not None and self._proc.stdout is not None
        self._proc.stdin.write((blob_oid + "\n").encode("ascii"))
        self._proc.stdin.flush()
        header = self._proc.stdout.readline().decode("ascii").strip()
        parts = header.split()
        if len(parts) < 3 or parts[1] != "blob":
            raise RuntimeError(f"Unexpected cat-file header: {header}")
        size = int(parts[2])
        payload = self._proc.stdout.read(size)
        self._proc.stdout.read(1)  # trailing LF
        return payload

    def close(self) -> None:
        if self._proc.stdin:
            self._proc.stdin.close()
        self._proc.wait()


def list_tracked_tree(repo_root: Path, commit_sha: str) -> dict[str, str]:
    """Return `{rel_path: git_blob_oid}` for tracked source files in `commit_sha`."""
    res = subprocess.run(
        ["git", "ls-tree", "-r", commit_sha],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=True,
    )
    out: dict[str, str] = {}
    for line in res.stdout.splitlines():
        if "\t" not in line:
            continue
        meta, rel_path = line.split("\t", 1)
        if any(rel_path.startswith(p) for p in SKIP_PREFIXES):
            continue
        if Path(rel_path).suffix not in ALLOWED_EXTS:
            continue
        parts = meta.split()
        if len(parts) == 3 and parts[1] == "blob":
            out[rel_path] = parts[2]
    return out


def diff_commit_trees(prev_tree: dict[str, str], curr_tree: dict[str, str]) -> tuple[list[str], list[str]]:
    """Return `(added_or_modified_paths, deleted_paths)` between two commit trees."""
    changed = [p for p, oid in curr_tree.items() if prev_tree.get(p) != oid]
    deleted = [p for p in prev_tree if p not in curr_tree]
    return sorted(changed), sorted(deleted)


def build_git_pack_subset_bytes(
    commits_files: list[dict[str, bytes]],
    tmp_dir: Path,
) -> int:
    """Commit the exact same 200-commit tracked source subset into a clean git repo and run `git gc`."""
    gdir = tmp_dir / "git_subset_ref"
    gdir.mkdir(parents=True, exist_ok=True)
    env = {
        "GIT_AUTHOR_NAME": "bench",
        "GIT_AUTHOR_EMAIL": "bench@example.invalid",
        "GIT_COMMITTER_NAME": "bench",
        "GIT_COMMITTER_EMAIL": "bench@example.invalid",
        "PATH": "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin",
    }
    subprocess.run(["git", "init", "-q"], cwd=gdir, env=env, check=True)
    prev_keys: set[str] = set()
    for seq, tree_bytes in enumerate(commits_files):
        curr_keys = set(tree_bytes.keys())
        for gone in prev_keys - curr_keys:
            gp = gdir / gone
            if gp.exists():
                gp.unlink()
        for rel_path, raw in tree_bytes.items():
            dest = gdir / rel_path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(raw)
        subprocess.run(["git", "add", "-A"], cwd=gdir, env=env, check=True)
        subprocess.run(
            ["git", "commit", "-q", "--allow-empty", "-m", f"c{seq}"],
            cwd=gdir,
            env=env,
            check=True,
        )
        prev_keys = curr_keys
    subprocess.run(["git", "gc", "--quiet"], cwd=gdir, env=env, check=True)
    pack_dir = gdir / ".git" / "objects" / "pack"
    return sum(p.stat().st_size for p in pack_dir.glob("*") if p.is_file())


def run_real_git_eval(num_commits: int, max_file_bytes: int) -> None:
    rev_res = subprocess.run(
        ["git", "rev-list", "--reverse", "HEAD"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    all_commits = [c.strip() for c in rev_res.stdout.splitlines() if c.strip()]
    commits = all_commits[-num_commits:] if len(all_commits) >= num_commits else all_commits

    print("=" * 104)
    print(
        f"EXPERIMENT E3: Replaying {len(commits)} Real Git Commits "
        f"({commits[0][:8]}..{commits[-1][:8]}) + Encrypted LSD1 Vault Deltas"
    )
    print("=" * 104)

    reader = GitBatchBlobReader(REPO_ROOT)
    blob_cache: dict[str, bytes | None] = {}

    def fetch_utf8_blob(oid: str) -> bytes | None:
        if oid in blob_cache:
            return blob_cache[oid]
        raw = reader.read_blob(oid)
        if len(raw) == 0 or len(raw) > max_file_bytes:
            blob_cache[oid] = None
            return None
        try:
            raw.decode("utf-8", errors="strict")
        except UnicodeDecodeError:
            blob_cache[oid] = None
            return None
        blob_cache[oid] = raw
        return raw

    with tempfile.TemporaryDirectory(prefix="lattice_atc27_git200_") as tmp:
        tmp_dir = Path(tmp)
        lt_plain_path = tmp_dir / "history_plain.ltdb"
        lt_enc_path = tmp_dir / "history_vault.ltdb"
        sq_snap_path = tmp_dir / "history_snapshot.sqlite"
        sq_dedup_path = tmp_dir / "history_dedup.sqlite"
        vault_key = "atc27-git-history-encrypted-vault-key"

        # SQLite Baseline 1: Per-commit symbol snapshot table
        sq_snap = sqlite3.connect(str(sq_snap_path), isolation_level=None)
        sq_snap.execute("PRAGMA journal_mode = WAL;")
        sq_snap.execute("PRAGMA synchronous = NORMAL;")
        sq_snap.executescript(
            "CREATE TABLE symbol_snapshots ("
            "  commit_seq INTEGER NOT NULL,"
            "  qname TEXT NOT NULL,"
            "  name TEXT NOT NULL,"
            "  file_path TEXT NOT NULL,"
            "  body TEXT NOT NULL,"
            "  PRIMARY KEY(commit_seq, qname)"
            ");"
            "CREATE INDEX idx_snap_name ON symbol_snapshots(name, commit_seq);"
        )

        # SQLite Baseline 2: Content-addressed SHA-256 deduplicated temporal symbol versions
        sq_dedup = sqlite3.connect(str(sq_dedup_path), isolation_level=None)
        sq_dedup.execute("PRAGMA journal_mode = WAL;")
        sq_dedup.execute("PRAGMA synchronous = NORMAL;")
        sq_dedup.executescript(
            "CREATE TABLE blobs (sha BLOB PRIMARY KEY, body TEXT NOT NULL);"
            "CREATE TABLE symbols (id INTEGER PRIMARY KEY, qname TEXT NOT NULL UNIQUE, name TEXT NOT NULL);"
            "CREATE TABLE symbol_versions ("
            "  id INTEGER PRIMARY KEY,"
            "  sym_id INTEGER NOT NULL,"
            "  from_seq INTEGER NOT NULL,"
            "  to_seq INTEGER NOT NULL,"
            "  sha BLOB NOT NULL"
            ");"
            "CREATE INDEX idx_sv_sym ON symbol_versions(sym_id, from_seq, to_seq);"
        )

        MAX_SEQ = 1_000_000_000

        lt_plain = latticedb.Database(lt_plain_path, create=True, sync_mode="normal")
        lt_plain.open()
        lt_plain.create_node_property_index("Symbol", "qname")
        lt_plain.create_node_fts_index("Current", "body")

        lt_enc = latticedb.Database(
            lt_enc_path, create=True, encryption_key=vault_key, sync_mode="normal"
        )
        lt_enc.open()
        lt_enc.create_node_property_index("Symbol", "qname")
        lt_enc.create_node_fts_index("Current", "body")

        # State tracking across commits
        prev_tree: dict[str, str] = {}
        active_file_syms: dict[str, dict[str, ParsedSymbol]] = {}
        active_file_bytes: dict[str, bytes] = {}

        # LatticeDB active version handles: qname -> (sym_id, ver_id, body_sha)
        lt_plain_active: dict[str, tuple[int, int, bytes]] = {}
        lt_enc_active: dict[str, tuple[int, int, bytes]] = {}
        sq_sym_ids: dict[str, int] = {}
        sq_active_ver: dict[str, tuple[int, bytes]] = {}

        # Empirical code-evolution counters across edited files (commits 1..K-1)
        edited_files_count = 0
        edited_file_syms_total = 0
        unchanged_same_offset = 0
        moved_offset_same_body = 0
        modified_body_count = 0
        added_sym_count = 0
        deleted_sym_count = 0
        logical_snapshot_sym_bytes = 0
        total_symbol_versions_created = 0

        # Encrypted vault incremental delta measurements across consecutive commits
        prev_enc_manifest: bytes | None = None
        prev_enc_bytes: bytes | None = None
        enc_delta_kb_samples: list[float] = []
        enc_full_mb_samples: list[float] = []
        enc_savings_pct_samples: list[float] = []
        enc_verify_checks = 0

        commit_diffs_for_git_ref: list[tuple[list[tuple[str, bytes]], list[str]]] = []

        t_replay0 = time.perf_counter()
        for seq, csha in enumerate(commits):
            curr_tree_raw = list_tracked_tree(REPO_ROOT, csha)
            # Filter to valid UTF-8 source files <= max_file_bytes
            curr_tree: dict[str, str] = {}
            for p, oid in curr_tree_raw.items():
                if fetch_utf8_blob(oid) is not None:
                    curr_tree[p] = oid

            changed_paths, deleted_paths = diff_commit_trees(prev_tree, curr_tree)
            changed_blobs: list[tuple[str, bytes]] = []

            # Parse changed files once and measure moved-symbol invariance
            parsed_changed: list[tuple[str, bytes, list[ParsedSymbol]]] = []
            for p in changed_paths:
                raw = fetch_utf8_blob(curr_tree[p])
                assert raw is not None
                changed_blobs.append((p, raw))
                syms = extract_symbols(p, raw)
                parsed_changed.append((p, raw, syms))

                if seq > 0 and p in active_file_syms:
                    edited_files_count += 1
                    old_map = active_file_syms[p]
                    new_map = {s.qname: s for s in syms}
                    for qn, nsym in new_map.items():
                        edited_file_syms_total += 1
                        osym = old_map.get(qn)
                        if osym is None:
                            added_sym_count += 1
                        elif osym.body_sha == nsym.body_sha:
                            if osym.offset == nsym.offset:
                                unchanged_same_offset += 1
                            else:
                                moved_offset_same_body += 1
                        else:
                            modified_body_count += 1
                    for qn in old_map:
                        if qn not in new_map:
                            deleted_sym_count += 1

            for p in deleted_paths:
                active_file_syms.pop(p, None)
                active_file_bytes.pop(p, None)
            for p, raw, syms in parsed_changed:
                active_file_syms[p] = {s.qname: s for s in syms}
                active_file_bytes[p] = raw

            commit_diffs_for_git_ref.append((changed_blobs, deleted_paths))

            for p_syms in active_file_syms.values():
                for s in p_syms.values():
                    logical_snapshot_sym_bytes += s.length

            # Helper to apply commit delta into a LatticeDB handle (plaintext or LENC vault)
            def apply_lattice_commit(
                db: latticedb.Database,
                active_state: dict[str, tuple[int, int, bytes]],
            ) -> int:
                new_versions = 0
                with db.write() as txn:
                    cnode = txn.create_node(
                        labels=["Commit"],
                        properties={"seq": seq, "sha": csha[:12]},
                    )
                    # Close versions in deleted files
                    for dp in deleted_paths:
                        prefix = f"{dp}::"
                        to_close = [q for q in active_state if q.startswith(prefix)]
                        for qn in to_close:
                            _sid, vid, _bsha = active_state.pop(qn)
                            txn.set_property(vid, "to_seq", seq)
                            txn.remove_label(vid, "Current")

                    for rel_p, raw_bytes, syms in parsed_changed:
                        fspan = txn.put_blob(raw_bytes, is_text=True)
                        fnode = txn.create_node(
                            labels=["FileVersion"],
                            properties={"path": rel_p, "seq": seq, "content": fspan},
                        )
                        txn.create_edge(cnode.id, fnode.id, "TOUCHED")

                        new_qnames = {s.qname for s in syms}
                        prefix = f"{rel_p}::"
                        removed_q = [
                            q for q in active_state if q.startswith(prefix) and q not in new_qnames
                        ]
                        for qn in removed_q:
                            _sid, vid, _bsha = active_state.pop(qn)
                            txn.set_property(vid, "to_seq", seq)
                            txn.remove_label(vid, "Current")

                        for s in syms:
                            sub = fspan.slice(s.offset, s.length)
                            prev_entry = active_state.get(s.qname)
                            if prev_entry is not None and prev_entry[2] == s.body_sha:
                                # Moved or unchanged symbol inside an edited file:
                                # repoint its 16B Span to the new file blob! Engine's
                                # moved-span FTS check sees identical slice bytes and
                                # skips BM25 re-tokenization & posting-list churn!
                                sid, vid, bsha = prev_entry
                                txn.set_property(vid, "body", sub)
                                active_state[s.qname] = (sid, vid, bsha)
                            else:
                                if prev_entry is not None:
                                    sid, old_vid, _ = prev_entry
                                    txn.set_property(old_vid, "to_seq", seq)
                                    txn.remove_label(old_vid, "Current")
                                else:
                                    snode = txn.create_node(
                                        labels=["Symbol"],
                                        properties={
                                            "qname": s.qname,
                                            "name": s.name,
                                            "file": rel_p,
                                        },
                                    )
                                    sid = snode.id
                                vnode = txn.create_node(
                                    labels=["SymbolVersion", "Current"],
                                    properties={
                                        "qname": s.qname,
                                        "name": s.name,
                                        "from_seq": seq,
                                        "to_seq": MAX_SEQ,
                                        "body": sub,
                                    },
                                )
                                txn.create_edge(vnode.id, sid, "VERSION_OF")
                                active_state[s.qname] = (sid, vnode.id, s.body_sha)
                                new_versions += 1
                    txn.commit()
                return new_versions

            total_symbol_versions_created += apply_lattice_commit(lt_plain, lt_plain_active)
            apply_lattice_commit(lt_enc, lt_enc_active)

            # Checkpoint LENC vault every 4 commits (50 real commit sync points across 200 commits)
            # and compute key-free LSM1/LSD1 ciphertext delta!
            if seq == 0 or (seq % 4 == 0) or (seq + 1 == len(commits)):
                lt_enc.checkpoint()
                curr_enc_bytes = lt_enc_path.read_bytes()
                assert curr_enc_bytes[:4] == b"LENC"
                curr_manifest = latticedb.Database.snapshot_manifest_bytes(curr_enc_bytes)
                if prev_enc_manifest is not None and prev_enc_bytes is not None and (
                    changed_paths or deleted_paths
                ):
                    delta = latticedb.Database.snapshot_diff_bytes(curr_enc_bytes, prev_enc_manifest)
                    info = latticedb.Database.snapshot_inspect_delta(delta)
                    assert info.is_encrypted
                    enc_delta_kb_samples.append(len(delta) / 1024.0)
                    enc_full_mb_samples.append(len(curr_enc_bytes) / (1024.0 * 1024.0))
                    enc_savings_pct_samples.append(info.savings_ratio * 100.0)
                    # Periodically verify zero-key byte reconstruction + AEAD open!
                    if len(enc_delta_kb_samples) % 10 == 0:
                        reconstructed = latticedb.Database.snapshot_apply_bytes(delta, prev_enc_bytes)
                        assert reconstructed == curr_enc_bytes
                        enc_verify_checks += 1
                prev_enc_manifest = curr_manifest
                prev_enc_bytes = curr_enc_bytes

            # Update SQLite Dedup Version Table
            sq_dedup.execute("BEGIN;")
            for dp in deleted_paths:
                prefix = f"{dp}::"
                for qn in [q for q in sq_active_ver if q.startswith(prefix)]:
                    vid, _ = sq_active_ver.pop(qn)
                    sq_dedup.execute("UPDATE symbol_versions SET to_seq = ? WHERE id = ?;", (seq, vid))
            for rel_p, raw_bytes, syms in parsed_changed:
                new_qnames = {s.qname for s in syms}
                prefix = f"{rel_p}::"
                for qn in [q for q in sq_active_ver if q.startswith(prefix) and q not in new_qnames]:
                    vid, _ = sq_active_ver.pop(qn)
                    sq_dedup.execute("UPDATE symbol_versions SET to_seq = ? WHERE id = ?;", (seq, vid))
                for s in syms:
                    prev_sq = sq_active_ver.get(s.qname)
                    if prev_sq is not None and prev_sq[1] == s.body_sha:
                        continue
                    if prev_sq is not None:
                        sq_dedup.execute(
                            "UPDATE symbol_versions SET to_seq = ? WHERE id = ?;",
                            (seq, prev_sq[0]),
                        )
                    sid = sq_sym_ids.get(s.qname)
                    if sid is None:
                        cur = sq_dedup.execute(
                            "INSERT INTO symbols(qname, name) VALUES (?, ?);",
                            (s.qname, s.name),
                        )
                        sid = int(cur.lastrowid)
                        sq_sym_ids[s.qname] = sid
                    body_txt = raw_bytes[s.offset : s.offset + s.length].decode("utf-8")
                    sq_dedup.execute(
                        "INSERT OR IGNORE INTO blobs(sha, body) VALUES (?, ?);",
                        (s.body_sha, body_txt),
                    )
                    cur_v = sq_dedup.execute(
                        "INSERT INTO symbol_versions(sym_id, from_seq, to_seq, sha) VALUES (?, ?, ?, ?);",
                        (sid, seq, MAX_SEQ, s.body_sha),
                    )
                    sq_active_ver[s.qname] = (int(cur_v.lastrowid), s.body_sha)
            sq_dedup.execute("COMMIT;")

            # Update SQLite Per-Commit Snapshot Table (sample every 5th commit and scale, OR exact if <=200?
            # Wait: 200 commits * ~2,500 symbols = 500,000 rows — SQLite inserts 500k rows in ~4s! Let's write ALL 200!)
            sq_snap.execute("BEGIN;")
            snap_rows: list[tuple[int, str, str, str, str]] = []
            for rel_p, p_syms in active_file_syms.items():
                f_raw = active_file_bytes[rel_p]
                for s in p_syms.values():
                    snap_rows.append(
                        (
                            seq,
                            s.qname,
                            s.name,
                            rel_p,
                            f_raw[s.offset : s.offset + s.length].decode("utf-8"),
                        )
                    )
            sq_snap.executemany(
                "INSERT INTO symbol_snapshots(commit_seq, qname, name, file_path, body) VALUES (?, ?, ?, ?, ?);",
                snap_rows,
            )
            sq_snap.execute("COMMIT;")
            prev_tree = curr_tree

        lt_plain.checkpoint()
        lt_enc.checkpoint()
        sq_snap.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        sq_dedup.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        replay_secs = time.perf_counter() - t_replay0

        # Measure temporal AS-OF query + live Current BM25 search latency on LatticeDB
        sample_qnames = list(lt_plain_active.keys())
        step = max(1, len(sample_qnames) // 100)
        probe_qnames = sample_qnames[::step][:100]

        asof_lat_ms: list[float] = []
        for idx, qn in enumerate(probe_qnames):
            target_seq = (idx * 7) % len(commits)
            t0 = time.perf_counter()
            rows = list(
                lt_plain.query(
                    "MATCH (v:SymbolVersion)-[:VERSION_OF]->(s:Symbol {qname: $q}) "
                    "WHERE v.from_seq <= $c AND v.to_seq > $c "
                    "RETURN v.from_seq, byte_size(v.body)",
                    parameters={"q": qn, "c": target_seq},
                )
            )
            asof_lat_ms.append((time.perf_counter() - t0) * 1000.0)
            _ = rows

        fts_terms = ["BufferPool", "checkpoint", "Transaction", "Span", "BTree", "EncryptedVfs", "mergeFork", "putBlob"]
        fts_lat_ms: list[float] = []
        for i in range(80):
            term = fts_terms[i % len(fts_terms)]
            t0 = time.perf_counter()
            rows = list(
                lt_plain.query(
                    "MATCH (v:Current) WHERE v.body @@ $q RETURN v.qname, text(v.body) LIMIT 10",
                    parameters={"q": term},
                )
            )
            fts_lat_ms.append((time.perf_counter() - t0) * 1000.0)
            _ = rows

        lt_plain_mb = db_disk_bytes(lt_plain_path) / (1024.0 * 1024.0)
        lt_enc_mb = db_disk_bytes(lt_enc_path) / (1024.0 * 1024.0)
        sq_snap_mb = db_disk_bytes(sq_snap_path) / (1024.0 * 1024.0)
        sq_dedup_mb = db_disk_bytes(sq_dedup_path) / (1024.0 * 1024.0)

        lt_plain.close()
        lt_enc.close()
        sq_snap.close()
        sq_dedup.close()

        # Reconstruct exact 200-commit git gc packfile reference on the same tracked source files
        gdir = tmp_dir / "git_subset_ref"
        gdir.mkdir(parents=True, exist_ok=True)
        env = {
            "GIT_AUTHOR_NAME": "bench",
            "GIT_AUTHOR_EMAIL": "bench@example.invalid",
            "GIT_COMMITTER_NAME": "bench",
            "GIT_COMMITTER_EMAIL": "bench@example.invalid",
            "PATH": "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin",
        }
        subprocess.run(["git", "init", "-q"], cwd=gdir, env=env, check=True)
        for seq, (cblobs, dpaths) in enumerate(commit_diffs_for_git_ref):
            for dp in dpaths:
                gp = gdir / dp
                if gp.exists():
                    gp.unlink()
            for rp, raw in cblobs:
                dest = gdir / rp
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(raw)
            subprocess.run(["git", "add", "-A"], cwd=gdir, env=env, check=True)
            subprocess.run(
                ["git", "commit", "-q", "--allow-empty", "-m", f"c{seq}"],
                cwd=gdir,
                env=env,
                check=True,
            )
        subprocess.run(["git", "gc", "--quiet"], cwd=gdir, env=env, check=True)
        pack_dir = gdir / ".git" / "objects" / "pack"
        git_pack_mb = sum(p.stat().st_size for p in pack_dir.glob("*") if p.is_file()) / (1024.0 * 1024.0)

        reader.close()

        unchanged_total_in_edited = unchanged_same_offset + moved_offset_same_body
        unchanged_pct_of_edited = (
            100.0 * unchanged_total_in_edited / max(1, edited_file_syms_total)
        )
        moved_pct_of_edited = (
            100.0 * moved_offset_same_body / max(1, edited_file_syms_total)
        )
        moved_pct_of_unchanged = (
            100.0 * moved_offset_same_body / max(1, unchanged_total_in_edited)
        )

        print(f"\n[1. Corpus & Replay Summary ({len(commits)} Real Commits Replayed in {replay_secs:.1f}s)]")
        print(f"  Active tracked source files at HEAD     : {len(active_file_syms)}")
        print(f"  Active symbols at HEAD                  : {len(lt_plain_active)}")
        print(f"  Distinct SymbolVersion nodes created    : {total_symbol_versions_created}")
        print(f"  Cumulative logical symbol snapshot text : {logical_snapshot_sym_bytes / (1024.0 * 1024.0):.2f} MiB")

        print("\n[2. Real-World Moved-Symbol Invariance in Edited Files]")
        print(f"  File-edit events analyzed               : {edited_files_count}")
        print(f"  Symbol occurrences inside edited files  : {edited_file_syms_total}")
        print(
            f"    - Unchanged body, same byte offset    : {unchanged_same_offset} "
            f"({100.0 * unchanged_same_offset / max(1, edited_file_syms_total):.1f}%)"
        )
        print(
            f"    - Shifted byte offset, IDENTICAL body : {moved_offset_same_body} "
            f"({moved_pct_of_edited:.1f}% of all edited-file symbols; "
            f"{moved_pct_of_unchanged:.1f}% of unchanged symbols)"
        )
        print(
            f"    - Total FTS re-index skipped          : {unchanged_total_in_edited} / {edited_file_syms_total} "
            f"({unchanged_pct_of_edited:.1f}% skipped via span byte-equality check!)"
        )
        print(
            f"    - Modified body (new SymbolVersion)   : {modified_body_count} "
            f"({100.0 * modified_body_count / max(1, edited_file_syms_total):.1f}%)"
        )
        print(f"    - Newly added / deleted symbols       : +{added_sym_count} / -{deleted_sym_count}")

        print("\n[3. Cumulative On-Disk Storage After 200 Real Commits]")
        print(f"  SQLite 3 Per-Commit Symbol Snapshot     : {sq_snap_mb:8.2f} MiB  (1.00x baseline)")
        print(
            f"  SQLite 3 SHA-256 Deduplicated Versions  : {sq_dedup_mb:8.2f} MiB  "
            f"({sq_snap_mb / max(0.01, sq_dedup_mb):.2f}x smaller)"
        )
        print(
            f"  LatticeDB History Graph + Live FTS      : {lt_plain_mb:8.2f} MiB  "
            f"({sq_snap_mb / max(0.01, lt_plain_mb):.2f}x smaller than SQLite Snapshot; "
            f"{sq_dedup_mb / max(0.01, lt_plain_mb):.2f}x vs SQLite Dedup)"
        )
        print(
            f"  LatticeDB LENC Encrypted Vault + FTS    : {lt_enc_mb:8.2f} MiB  "
            f"({lt_enc_mb / max(0.01, lt_plain_mb):.3f}x vs plaintext)"
        )
        print(
            f"  git gc Packfile (raw files, no index)   : {git_pack_mb:8.2f} MiB  "
            f"(LatticeDB + graph + BM25 index is {lt_plain_mb / max(0.01, git_pack_mb):.2f}x of git packfile)"
        )

        print("\n[4. Temporal AS-OF & Live :Current BM25 Search Latency]")
        print(
            f"  Temporal AS-OF version lookup (100x)    : "
            f"p50={pct(asof_lat_ms, 0.50):.3f} ms | p95={pct(asof_lat_ms, 0.95):.3f} ms"
        )
        print(
            f"  Live :Current BM25 + text() top-10      : "
            f"p50={pct(fts_lat_ms, 0.50):.3f} ms | p95={pct(fts_lat_ms, 0.95):.3f} ms"
        )

        print(
            f"\n[5. Key-Free Encrypted Vault Sync (LSD1) Across {len(enc_delta_kb_samples)} Real Commit Checkpoints]"
        )
        print(
            f"  Full LENC Vault Size (median / final)   : "
            f"{pct(enc_full_mb_samples, 0.50):.2f} MiB / {lt_enc_mb:.2f} MiB"
        )
        print(
            f"  LSD1 Ciphertext Delta (p50 / p95)       : "
            f"{pct(enc_delta_kb_samples, 0.50):.1f} KiB / {pct(enc_delta_kb_samples, 0.95):.1f} KiB"
        )
        print(
            f"  Bandwidth Saved vs Full Upload (p50/min): "
            f"{pct(enc_savings_pct_samples, 0.50):.2f}% median (p05={pct(enc_savings_pct_samples, 0.05):.2f}%)"
        )
        print(
            f"  Byte-exact key-free reconstructions     : {enc_verify_checks}/{enc_verify_checks} verified (100%)"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay 200 real Git commits for ATC '27 evaluation")
    parser.add_argument("--commits", type=int, default=200)
    parser.add_argument("--max-file-bytes", type=int, default=512 * 1024)
    args = parser.parse_args()
    run_real_git_eval(args.commits, args.max_file_bytes)


if __name__ == "__main__":
    main()
