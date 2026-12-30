#!/usr/bin/env python3
"""Paper 3 (CIDR 2028) Evaluation:
Workload W2 (Quipu Multi-Agent Speculative Sandboxes):
Compares O(1) Page-Refcounted Copy-on-Write `Database.fork()` + `merge_fork()` against
traditional file-copy sandboxing across parallel speculative agent branches over a blob-backed
agent trace graph.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "bindings" / "python" / "src"))

import latticedb  # noqa: E402


def run_eval(num_steps: int, branches: list[int]) -> None:
    with tempfile.TemporaryDirectory(prefix="lattice_cidr28_cow_") as tmp:
        tmp_dir = Path(tmp)
        db_path = tmp_dir / "quipu_memory.ltdb"

        with latticedb.Database(db_path, create=True) as db:
            db.create_node_fts_index("Step", "output")
            with db.write() as txn:
                sys_prompt = txn.put_blob(
                    "You are Quipu, a local-first memory-augmented engineering agent.\n" * 128,
                    is_text=True,
                )
                run_node = txn.create_node(labels=["Run"], properties={"system_prompt": sys_prompt})
                for i in range(num_steps):
                    out_span = txn.put_blob(
                        f"ToolCall[{i}] trace output: analyzed module_{i % 97}.zig and verified invariants.\n"
                        * 8,
                        is_text=True,
                    )
                    s = txn.create_node(labels=["Step"], properties={"seq": i, "output": out_span})
                    txn.create_edge(run_node.id, s.id, "HAS_STEP")
                txn.commit()
            db.checkpoint()

            db_size_mb = db_path.stat().st_size / 1048576.0
            print(f"Base Quipu Trace DB ({num_steps} steps + deduplicated prompt/output blobs): {db_size_mb:.2f} MiB")
            print("")
            print(
                f"{'Branches':>8} | {'CoW fork() Total':>16} | {'CoW per Branch':>14} | "
                f"{'File-Copy Total':>15} | {'Speedup':>9} | {'3-Way merge_fork()':>18}"
            )
            print("-" * 96)

            for k in branches:
                # 1. O(1) Copy-on-Write forks + speculative writes + winning branch merge
                t0 = time.perf_counter()
                forks = [db.fork() for _ in range(k)]
                cow_fork_ms = (time.perf_counter() - t0) * 1000.0

                for b_idx, fdb in enumerate(forks):
                    with fdb.write() as ftx:
                        sp = ftx.put_blob(f"Speculative hypothesis #{b_idx} verified.", is_text=True)
                        ftx.create_node(labels=["Hypothesis"], properties={"branch": b_idx, "note": sp})
                        ftx.commit()

                t_merge = time.perf_counter()
                merge_stats = db.merge_fork(forks[0])
                merge_ms = (time.perf_counter() - t_merge) * 1000.0
                assert merge_stats.nodes_added >= 1

                for fdb in forks:
                    fdb.close()

                # 2. File-copy baseline (`cp` + open)
                t_cp = time.perf_counter()
                copied_paths: list[Path] = []
                for b_idx in range(k):
                    dst = tmp_dir / f"copy_{k}_{b_idx}.ltdb"
                    shutil.copyfile(db_path, dst)
                    with latticedb.Database(dst) as cdb:
                        with cdb.write() as ctx:
                            ctx.create_node(labels=["Hypothesis"], properties={"branch": b_idx})
                            ctx.commit()
                    copied_paths.append(dst)
                cp_ms = (time.perf_counter() - t_cp) * 1000.0
                for p in copied_paths:
                    p.unlink(missing_ok=True)
                    p.with_name(p.name + "-wal").unlink(missing_ok=True)

                speedup = cp_ms / max(0.001, cow_fork_ms)
                print(
                    f"{k:8d} | {cow_fork_ms:13.2f} ms | {cow_fork_ms / k:11.3f} ms | "
                    f"{cp_ms:12.2f} ms | {speedup:8.1f}x | {merge_ms:15.2f} ms"
                )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=int, default=3000)
    args = parser.parse_args()
    run_eval(args.steps, [1, 4, 16, 32])


if __name__ == "__main__":
    main()
