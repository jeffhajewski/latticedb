#!/usr/bin/env python3
"""Paper 1 (ACM SIGOPS ATC '27) Security & Encryption Evaluation:
1. Plaintext `.ltdb` vs `LENC` (XChaCha20-Poly1305 page-AEAD + HKDF-SHA256) runtime overhead
   across bulk ingest, 2-hop graph traversal, BM25 FTS, Span text hydration, and point updates.
2. Key-Free `LSD1` Delta & On-Disk `LENC` Adversarial Tamper-Rejection Audit (500 / 500 trials).
"""

from __future__ import annotations

import argparse
import random
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "bindings" / "python" / "src"))

import latticedb  # noqa: E402


def pct(samples_ms: list[float], q: float) -> float:
    ordered = sorted(samples_ms)
    idx = min(len(ordered) - 1, max(0, int(round((len(ordered) - 1) * q))))
    return ordered[idx]


def benchmark_mode(tmp_dir: Path, name: str, encryption_key: str | None, n_nodes: int) -> dict[str, float]:
    db_path = tmp_dir / f"{name}.ltdb"
    # Time database open (isolates one-time Argon2id KDF cost from steady-state page AEAD cost)
    t_open0 = time.perf_counter()
    db = latticedb.Database(
        db_path,
        create=True,
        cache_size_mb=32,
        encryption_key=encryption_key,
    )
    db.open()
    open_create_ms = (time.perf_counter() - t_open0) * 1000.0

    try:
        db.create_node_property_index("Record", "key")
        db.create_node_fts_index("Record", "body")

        t0 = time.perf_counter()
        raw_bytes = 0
        batch = 1500
        for base in range(0, n_nodes, batch):
            with db.write() as txn:
                prev_id = None
                for i in range(base, min(n_nodes, base + batch)):
                    payload = (
                        f"Record #{i:06d} token_{i % 64:03d}: "
                        + ("confidential graph-blob page-aead evaluation segment; " * 20)
                    )
                    raw_bytes += len(payload)
                    sp = txn.put_blob(payload, is_text=True)
                    node = txn.create_node(
                        labels=["Record"],
                        properties={
                            "key": f"rec_{i:06d}",
                            "kind": f"k_{i & 3}",
                            "flag": 0,
                            "body": sp,
                        },
                    )
                    nid = node.id
                    if prev_id is not None:
                        txn.create_edge(prev_id, nid, "LINKS")
                    prev_id = nid
                txn.commit()
        db.checkpoint()
        ingest_ms = (time.perf_counter() - t0) * 1000.0
    finally:
        db.close()

    file_mib = db_path.stat().st_size / 1048576.0

    # Reopen with 16 MiB pool to measure KDF reopen latency + steady-state queries
    t_reopen0 = time.perf_counter()
    with latticedb.Database(db_path, cache_size_mb=16, encryption_key=encryption_key) as db:
        reopen_ms = (time.perf_counter() - t_reopen0) * 1000.0

        trav_ms: list[float] = []
        for q in range(200):
            k = f"rec_{(q * 53) % (n_nodes - 5):06d}"
            t0 = time.perf_counter()
            _ = db.query(
                "MATCH (a:Record {key: $k})-[:LINKS]->(b:Record)-[:LINKS]->(c:Record) "
                "RETURN c.key, c.kind",
                parameters={"k": k},
            )
            trav_ms.append((time.perf_counter() - t0) * 1000.0)

        fts_ms: list[float] = []
        hydrate_ms: list[float] = []
        for q in range(100):
            tok = f"token_{q % 64:03d}"
            t0 = time.perf_counter()
            _ = db.query(
                "MATCH (r:Record) WHERE r.body @@ $q RETURN r.key LIMIT 20",
                parameters={"q": tok},
            )
            fts_ms.append((time.perf_counter() - t0) * 1000.0)

            t0 = time.perf_counter()
            _ = db.query(
                "MATCH (r:Record) WHERE r.body @@ $q RETURN r.key, text(r.body) LIMIT 20",
                parameters={"q": tok},
            )
            hydrate_ms.append((time.perf_counter() - t0) * 1000.0)

        t0 = time.perf_counter()
        with db.write() as txn:
            for u in range(2000):
                txn.set_property(((u * 7) % n_nodes) + 1, "flag", 1)
            txn.commit()
        db.checkpoint()
        upd_ms = (time.perf_counter() - t0) * 1000.0

    return {
        "file_mib": file_mib,
        "raw_mib": raw_bytes / 1048576.0,
        "open_create_ms": open_create_ms,
        "reopen_ms": reopen_ms,
        "ingest_ms": ingest_ms,
        "ingest_mibs": (raw_bytes / 1048576.0) / (ingest_ms / 1000.0),
        "trav_p50": pct(trav_ms, 0.50),
        "trav_p95": pct(trav_ms, 0.95),
        "fts_p50": pct(fts_ms, 0.50),
        "fts_p95": pct(fts_ms, 0.95),
        "hyd_p50": pct(hydrate_ms, 0.50),
        "hyd_p95": pct(hydrate_ms, 0.95),
        "upd_ms": upd_ms,
    }


def run_tamper_audit(tmp_dir: Path) -> None:
    print("\n" + "=" * 100)
    print("ADVERSARIAL TAMPER-REJECTION AUDIT: Key-Free LSD1 Delta & LENC Page-AEAD (500 Trials)")
    print("=" * 100)

    key = "atc27-tamper-audit-secret-key"
    vault_path = tmp_dir / "audit_vault.ltdb"
    with latticedb.Database(vault_path, create=True, encryption_key=key) as db:
        with db.write() as txn:
            for i in range(600):
                sp = txn.put_blob(f"Confidential record {i}: " + ("payload " * 40), is_text=True)
                txn.create_node(labels=["Secret"], properties={"idx": i, "body": sp})
            txn.commit()
        db.checkpoint()

    base_bytes = vault_path.read_bytes()
    base_manifest = latticedb.Database.snapshot_manifest_bytes(base_bytes)

    with latticedb.Database(vault_path, encryption_key=key) as db:
        with db.write() as txn:
            for i in range(0, 60, 3):
                sp = txn.put_blob(f"Modified record {i}: " + ("updated " * 40), is_text=True)
                txn.set_property(i + 1, "body", sp)
            txn.commit()
        db.checkpoint()

    target_bytes = vault_path.read_bytes()
    valid_delta = latticedb.Database.snapshot_diff_bytes(target_bytes, base_manifest)
    assert latticedb.Database.snapshot_apply_bytes(valid_delta, base_bytes) == target_bytes

    rng = random.Random(20270119)
    delta_len = len(valid_delta)

    categories: list[tuple[str, int, int]] = [
        ("LSD1 Header / Magic / Metadata (bytes 0..48)", 0, min(48, delta_len - 4)),
        ("LSD1 Page-Index / Digest Directory (bytes 48..256)", 48, min(256, delta_len - 4)),
        ("LSD1 Encrypted Page Payload Region", min(256, delta_len // 4), delta_len - 4),
        ("LSD1 CRC32C Trailer & Truncation", max(0, delta_len - 4), delta_len),
    ]

    for label, lo, hi in categories:
        rejected = 0
        trials = 100
        for t in range(trials):
            mut = bytearray(valid_delta)
            if label.endswith("Truncation") and (t % 2 == 1):
                cut = rng.randint(1, delta_len - 1)
                corrupted = bytes(mut[:cut])
            else:
                pos = rng.randint(lo, max(lo, hi - 1))
                bit = 1 << rng.randint(0, 7)
                mut[pos] ^= bit
                corrupted = bytes(mut)
            try:
                out = latticedb.Database.snapshot_apply_bytes(corrupted, base_bytes)
                if out != target_bytes:
                    pass
            except Exception:
                rejected += 1
        print(f"  {label:<52} : {rejected:3d} / {trials:3d} rejected without key ({rejected * 100 / trials:.1f}%)")
        assert rejected == trials, f"Expected 100% rejection in {label}, got {rejected}/{trials}"

    # Category 5: Direct on-disk LENC ciphertext/Poly1305 tag bit-flips across ANY byte of the file
    # (`db.backup()` reads every physical 4,136-byte LENC block through EncryptedVfs AEAD verification)
    aead_rejected = 0
    trials = 100
    tampered_path = tmp_dir / "tampered_lenc.ltdb"
    verify_bak = tmp_dir / "verify_bak.ltdb"
    for _ in range(trials):
        mut = bytearray(target_bytes)
        pos = rng.randint(0, len(mut) - 1)
        mut[pos] ^= 1 << rng.randint(0, 7)
        tampered_path.write_bytes(bytes(mut))
        verify_bak.unlink(missing_ok=True)
        try:
            with latticedb.Database(tampered_path, encryption_key=key) as db:
                db.backup(verify_bak)
        except Exception:
            aead_rejected += 1
    print(
        f"  {'On-Disk LENC XChaCha20-Poly1305 Bit-Flip Detection':<52} : "
        f"{aead_rejected:3d} / {trials:3d} rejected by AEAD ({aead_rejected * 100 / trials:.1f}%)"
    )
    assert aead_rejected == trials


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nodes", type=int, default=12_000, help="Number of nodes+blobs for AEAD overhead")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="lattice_atc27_lenc_") as tmp:
        tmp_dir = Path(tmp)
        print("=" * 100)
        print(f"PLAINTEXT vs LENC (XChaCha20-Poly1305 Page-AEAD) OVERHEAD ({args.nodes} nodes + Span blobs)")
        print("=" * 100)
        plain = benchmark_mode(tmp_dir, "plain", None, args.nodes)
        enc = benchmark_mode(tmp_dir, "lenc", "atc27-aead-benchmark-key", args.nodes)

        rows = [
            ("Database File Size (MiB)", plain["file_mib"], enc["file_mib"]),
            ("Open / HKDF-SHA256 KDF Latency (ms)", plain["reopen_ms"], enc["reopen_ms"]),
            ("Bulk Ingest + Checkpoint (ms)", plain["ingest_ms"], enc["ingest_ms"]),
            ("Bulk Ingest Throughput (MiB/s)", plain["ingest_mibs"], enc["ingest_mibs"]),
            ("2-Hop Filtered Traversal p50 (ms)", plain["trav_p50"], enc["trav_p50"]),
            ("2-Hop Filtered Traversal p95 (ms)", plain["trav_p95"], enc["trav_p95"]),
            ("BM25 FTS Top-20 Metadata p50 (ms)", plain["fts_p50"], enc["fts_p50"]),
            ("BM25 FTS Top-20 + Span Text p50 (ms)", plain["hyd_p50"], enc["hyd_p50"]),
            ("BM25 FTS Top-20 + Span Text p95 (ms)", plain["hyd_p95"], enc["hyd_p95"]),
            ("2,000 Point Updates + Checkpoint (ms)", plain["upd_ms"], enc["upd_ms"]),
        ]
        print(f"{'Metric':<40} | {'Plaintext':>12} | {'LENC AEAD':>12} | {'Ratio (Enc/Plain)':>18}")
        print("-" * 92)
        for title, pv, ev in rows:
            print(f"{title:<40} | {pv:12.2f} | {ev:12.2f} | {ev / max(0.001, pv):17.2f}x")

        run_tamper_audit(tmp_dir)


if __name__ == "__main__":
    main()
