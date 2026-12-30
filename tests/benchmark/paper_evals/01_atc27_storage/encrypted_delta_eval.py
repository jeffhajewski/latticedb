#!/usr/bin/env python3
"""Paper 1 (ACM SIGOPS ATC '27) Evaluation:
Zero-Knowledge Encrypted Vault Sync (LENC + LSM1/LSD1) vs Full Upload, Zlib/Gzip, and Rolling-Block Checksums.

Demonstrates why traditional byte/rolling-checksum delta tools (e.g. rsync) achieve ~0% savings
on re-salted or per-page AEAD-encrypted database files, whereas LatticeDB's page-aligned LSM1/LSD1
protocol computes, inspects, and applies 95-99%+ bandwidth-saving deltas directly on LENC ciphertext
without giving the sync server the encryption key.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "bindings" / "python" / "src"))

import latticedb  # noqa: E402


def rolling_block_overlap_ratio(base: bytes, target: bytes, block_size: int = 4096) -> float:
    """Upper-bound fixed/rolling block deduplication savings between two byte images."""
    base_hashes = {
        hashlib.blake2b(base[i : i + block_size], digest_size=16).digest()
        for i in range(0, len(base), block_size)
    }
    if not target:
        return 0.0
    total_blocks = 0
    matched_blocks = 0
    for i in range(0, len(target), block_size):
        total_blocks += 1
        h = hashlib.blake2b(target[i : i + block_size], digest_size=16).digest()
        if h in base_hashes:
            matched_blocks += 1
    return matched_blocks / max(1, total_blocks)


def run_eval(num_notes: int, edit_fractions: list[float]) -> None:
    key = "atc27-zero-knowledge-vault-passphrase"
    with tempfile.TemporaryDirectory(prefix="lattice_atc27_enc_delta_") as tmp:
        tmp_dir = Path(tmp)
        vault_path = tmp_dir / "vault.ltdb"
        rekeyed_backup_path = tmp_dir / "vault_backup.ltdb"

        t0 = time.perf_counter()
        with latticedb.Database(vault_path, create=True, encryption_key=key) as db:
            db.create_node_property_index("Note", "idx")
            with db.write() as txn:
                shared_prompt = txn.put_blob(
                    ("System context: confidential clinical/engineering vault.\n" * 64),
                    is_text=True,
                )
                for i in range(num_notes):
                    body = txn.put_blob(
                        f"# Note {i}\nDetailed observation {i}: "
                        + ("encrypted page-AEAD payload segment. " * 18),
                        is_text=True,
                    )
                    txn.create_node(
                        labels=["Note"],
                        properties={"idx": i, "prompt": shared_prompt, "body": body, "rev": 1},
                    )
                txn.commit()
            db.checkpoint()
            db.backup(rekeyed_backup_path)
        build_s = time.perf_counter() - t0

        v1_bytes = vault_path.read_bytes()
        backup_bytes = rekeyed_backup_path.read_bytes()
        assert v1_bytes[:4] == b"LENC" and backup_bytes[:4] == b"LENC"

        # Untrusted server computes v1 manifest WITHOUT encryption key!
        v1_manifest = latticedb.Database.snapshot_manifest_bytes(v1_bytes)
        rekey_overlap = rolling_block_overlap_ratio(v1_bytes, backup_bytes)

        print(f"Built LENC vault ({num_notes} notes + blobs): {len(v1_bytes) / 1048576:.2f} MiB in {build_s:.2f}s")
        print(f"  LSM1 key-free manifest size : {len(v1_manifest) / 1024:.1f} KiB")
        print(f"  Re-salted backup 4KB match  : {rekey_overlap * 100:.2f}% (ciphertext indistinguishability)")
        print("")
        print(
            f"{'Edited %':>9} | {'Notes Edited':>12} | {'Full LENC':>10} | {'Gzip LENC':>10} | "
            f"{'LSD1 Delta':>10} | {'Bandwidth Saved':>15} | {'Apply+CRC32C':>12}"
        )
        print("-" * 94)

        for frac in edit_fractions:
            k = max(1, int(round(num_notes * frac)))
            with latticedb.Database(vault_path, encryption_key=key) as db:
                with db.write() as txn:
                    for j in range(k):
                        idx = (j * 997) % num_notes
                        new_body = txn.put_blob(
                            f"# Note {idx} (rev {frac})\nUpdated confidential entry {j} at {frac}: "
                            + ("revised encrypted observation. " * 18),
                            is_text=True,
                        )
                        txn.upsert_node_by_key(
                            "Note",
                            "idx",
                            idx,
                            properties={"body": new_body, "rev": 2},
                        )
                    txn.commit()
                db.checkpoint()

            target_bytes = vault_path.read_bytes()
            gzip_bytes = gzip.compress(target_bytes, compresslevel=6)

            # Untrusted server computes & applies delta WITHOUT encryption key!
            delta = latticedb.Database.snapshot_diff_bytes(target_bytes, v1_manifest)
            info = latticedb.Database.snapshot_inspect_delta(delta)
            assert info.is_encrypted and not info.is_bootstrap

            t_apply = time.perf_counter()
            reconstructed = latticedb.Database.snapshot_apply_bytes(delta, v1_bytes)
            apply_ms = (time.perf_counter() - t_apply) * 1000.0
            assert reconstructed == target_bytes

            saved_pct = (1.0 - (len(delta) / len(target_bytes))) * 100.0
            print(
                f"{frac * 100:8.2f}% | {k:12d} | {len(target_bytes) / 1024:8.1f} K | "
                f"{len(gzip_bytes) / 1024:8.1f} K | {len(delta) / 1024:8.1f} K | "
                f"{saved_pct:14.2f}% | {apply_ms:9.2f} ms"
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--notes", type=int, default=4000, help="Number of encrypted notes")
    args = parser.parse_args()
    run_eval(args.notes, [0.0005, 0.0025, 0.01, 0.05])


if __name__ == "__main__":
    main()
