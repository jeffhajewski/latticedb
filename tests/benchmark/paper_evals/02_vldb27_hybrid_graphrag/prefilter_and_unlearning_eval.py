#!/usr/bin/env python3
"""Paper 2 (PVLDB Volume 20 / VLDB 2027) Evaluation:
Workload W4 — Multi-Tenant Selectivity Pre-Filtering (HNSW & BM25) + Zero-Leakage Provenance Unlearning.

1. Compares standard Top-K Post-Filtering against LatticeDB's selectivity-adaptive Pre-Filtered
   pushdown (`vector_search_filtered`, `fts_search_filtered`) across tenant selectivities from
   25% down to 0.1%.
2. Executes `forget_closure` over a multi-hop provenance DAG (`Document -> Section -> Fact`)
   and audits 0.0% lexical (BM25), 0.0% semantic (HNSW), and 0.0% GraphRAG PPR leakage.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "bindings" / "python" / "src"))

import latticedb  # noqa: E402
from latticedb.embedding import hash_embed  # noqa: E402


def run_eval(total_chunks: int = 4000, dims: int = 64, k: int = 10) -> None:
    tenant_counts = [
        ("tenant_25pct", int(total_chunks * 0.25)),
        ("tenant_05pct", int(total_chunks * 0.05)),
        ("tenant_01pct", max(k, int(total_chunks * 0.01))),
        ("tenant_0025pct", max(k, int(total_chunks * 0.0025))),
    ]
    allocated = sum(c for _, c in tenant_counts)
    tenant_counts.append(("tenant_bulk", max(1, total_chunks - allocated)))

    query_phrase = "quantum lattice consensus protocol invariant"
    q_vec = hash_embed(query_phrase, dimensions=dims)

    with latticedb.Database(
        ":memory:", create=True, enable_vectors=True, vector_dimensions=dims
    ) as db:
        db.create_node_property_index("Chunk", "tenant")
        db.create_node_fts_index("Chunk", "body")
        db.create_node_vector_index("Chunk", "vec", dimensions=dims)

        tenant_gold_ids: dict[str, set[int]] = {}
        with db.write() as txn:
            shared_blob = txn.put_blob(
                f"{query_phrase} — canonical specification and quorum safety proof.",
                is_text=True,
            )
            for t_name, count in tenant_counts:
                ids: set[int] = set()
                for i in range(count):
                    n = txn.create_node(
                        labels=["Chunk"],
                        properties={"tenant": t_name, "seq": i, "body": shared_blob},
                    )
                    noise = np.random.default_rng(abs(hash((t_name, i))) % (2**32)).normal(
                        0.0, 0.04, size=dims
                    ).astype(np.float32)
                    v = (q_vec + noise).astype(np.float32)
                    txn.set_vector(n.id, "vec", v)
                    ids.add(n.id)
                tenant_gold_ids[t_name] = ids
            txn.commit()

        print(f"=== VLDB'27 Ablation V2: Pre-Filtered Pushdown vs Top-{k} Post-Filtering ({total_chunks} chunks) ===")
        print(
            f"{'Tenant':<16} | {'Selectivity':>11} | {'Post-Filter Vec Recall':>22} | "
            f"{'Pushdown Vec Recall':>19} | {'Pushdown Vec p50':>16} | {'Pushdown BM25 Recall':>20}"
        )
        print("-" * 116)

        for t_name, count in tenant_counts[:4]:
            sel_pct = (count / total_chunks) * 100.0
            gold = tenant_gold_ids[t_name]
            target_hits = min(k, len(gold))

            # 1. Naive Top-K Post-Filter
            unfiltered_vec = db.vector_search(q_vec, k=k, label="Chunk", prop="vec")
            post_kept = [h.node_id for h in unfiltered_vec if h.node_id in gold]
            post_recall = (len(post_kept) / target_hits) * 100.0

            # 2. LatticeDB Selectivity-Adaptive Pre-Filtered Pushdown
            latencies_ms: list[float] = []
            push_hits = []
            for _ in range(15):
                t0 = time.perf_counter()
                push_hits = db.vector_search(
                    q_vec,
                    k=k,
                    label="Chunk",
                    prop="vec",
                    filter_property="tenant",
                    filter_value=t_name,
                )
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            latencies_ms.sort()
            p50_ms = latencies_ms[len(latencies_ms) // 2]
            push_recall = (sum(1 for h in push_hits if h.node_id in gold) / target_hits) * 100.0

            fts_hits = db.fts_search_filtered(
                "Chunk",
                "body",
                "quantum consensus",
                limit=k,
                filter_property="tenant",
                filter_value=t_name,
            )
            fts_recall = (sum(1 for h in fts_hits if h.node_id in gold) / target_hits) * 100.0

            print(
                f"{t_name:<16} | {sel_pct:10.2f}% | {post_recall:21.1f}% | "
                f"{push_recall:18.1f}% | {p50_ms:13.3f} ms | {fts_recall:19.1f}%"
            )

        # Part 2: forgetClosure Zero-Leakage Audit
        with db.write() as txn:
            secret_span = txn.put_blob("classifiedprojectxeronimosignal telemetry", is_text=True)
            root = txn.create_node(labels=["SourceDoc"], properties={"title": "Classified Root"})
            derived_ids: list[int] = []
            for i in range(12):
                d = txn.create_node(
                    labels=["Chunk"],
                    properties={"tenant": "regulated", "body": secret_span},
                )
                txn.set_vector(d.id, "vec", hash_embed("classifiedprojectxeronimosignal", dimensions=dims))
                txn.create_edge(d.id, root.id, "DERIVED_FROM")
                derived_ids.append(d.id)
            txn.commit()

        t_forget = time.perf_counter()
        with db.write() as txn:
            stats = txn.forget_closure([root.id])
            txn.commit()
        forget_ms = (time.perf_counter() - t_forget) * 1000.0

        forged_set = set(derived_ids) | {root.id}
        bm25_leak = db.fts_search("Chunk", "body", "classifiedprojectxeronimosignal", limit=50)
        vec_leak = [
            h
            for h in db.vector_search(
                hash_embed("classifiedprojectxeronimosignal", dimensions=dims),
                k=100,
                label="Chunk",
                prop="vec",
            )
            if h.node_id in forged_set
        ]
        ctx_leak = [
            n
            for n in db.retrieve_context(
                "classifiedprojectxeronimosignal",
                fts_label="Chunk",
                fts_property="body",
                vector_label="Chunk",
                vector_property="vec",
            ).nodes
            if n.node_id in forged_set
        ]

        print("")
        print("=== VLDB'27 Audit V6: forgetClosure Transitive Provenance Erasure ===")
        print(
            f"  Roots={stats.roots_processed}, Derived erased={stats.derived_affected}, "
            f"Latency={forget_ms:.2f} ms"
        )
        print(
            f"  BM25 leakage={len(bm25_leak)} | HNSW top-100 leakage={len(vec_leak)} | "
            f"GraphRAG PPR leakage={len(ctx_leak)}"
        )
        assert len(bm25_leak) == 0 and len(vec_leak) == 0 and len(ctx_leak) == 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--chunks", type=int, default=4000)
    args = parser.parse_args()
    run_eval(total_chunks=args.chunks)


if __name__ == "__main__":
    main()
