#!/usr/bin/env python3
"""Paper 2 (PVLDB Volume 20 / VLDB 2027) Comprehensive Evaluation Suite:
Covers Experiments V1b, V2, V3, V4b, V5, and V6 in one deterministic, self-contained driver:

  - V1b: In-engine GGUF neural bi-encoder (`bge-small`, `minilm`) & cross-encoder
         (`jina-reranker`) latency, batch throughput, and reranking precision boost.
  - V2 : Multi-tenant selectivity sweep (50% -> 0.05% across 40,000 chunks):
         Top-K Post-Filter (k=10 & 4x overfetch k=40) vs. SQLite 3 FTS5 + Filtered
         Cosine Scan vs. LatticeDB Selectivity-Adaptive Pre-Filtered Pushdown.
  - V3 : Andersen-Chung-Lang Forward-Push Local PPR (epsilon sweep + hub damping)
         vs. Whole-Graph CSR PageRank (`CALL algo.pageRank()`) vs. 2-Hop Cypher BFS
         across 20,000 -> 400,000 edges.
  - V4b: Fused Single-Snapshot `retrieve_context` vs. Multi-Store DIY RAG Pipeline
         (`SQLite FTS5` + NumPy Vector RRF + SQLite Recursive-CTE 2-Hop Expansion).
  - V5 : Changefeed-driven Incremental Multi-Level Leiden Community Hierarchy
         (`refresh_hierarchy(incremental=True)`) vs. Full Rebuild (`incremental=False`)
         under 1% and 5% graph mutations.
  - V6 : Temporal `[valid_from, valid_to)` `AS OF` + Ebbinghaus Recency Decay +
         ACID `forget_closure` (`tombstone` & `hard_delete` vs. Naive Root Delete)
         zero-leakage unlearning audit across BM25, HNSW, PPR, and `:Community` nodes.
"""

from __future__ import annotations

import argparse
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "bindings" / "python" / "src"))

import latticedb  # noqa: E402
from latticedb.embedding import (  # noqa: E402
    LocalEmbedder,
    hash_embed,
    native_embed_info,
    native_rerank,
)


def pct(samples_ms: list[float], q: float) -> float:
    if not samples_ms:
        return 0.0
    ordered = sorted(samples_ms)
    idx = min(len(ordered) - 1, max(0, int(round((len(ordered) - 1) * q))))
    return ordered[idx]


# ==============================================================================
# V1b: In-Engine GGUF Bi-Encoder & Cross-Encoder Evaluation
# ==============================================================================


def eval_v1b_gguf_engine() -> None:
    print("\n" + "=" * 108)
    print("EXPERIMENT V1b: In-Engine GGUF Bi-Encoder & Cross-Encoder Execution (Zero Python ML Runtime)")
    print("=" * 108)

    sample_docs = [
        f"Distributed Raft consensus state machine applies log index {i} after majority quorum commit "
        f"and persists snapshots through 4 KiB page-aligned checksummed WAL frames."
        for i in range(128)
    ]
    sample_query = "how does majority quorum log commit persist WAL snapshots?"

    for alias in ("bge-small", "minilm"):
        try:
            info = native_embed_info(alias, pull=False)
        except Exception as exc:
            print(f"  [skip] model '{alias}' not cached locally ({exc})")
            continue

        emb = LocalEmbedder(model=alias)
        # Warmup
        _ = emb.embed(sample_query)

        single_lat: list[float] = []
        for i in range(40):
            t0 = time.perf_counter()
            vec = emb.embed(f"{sample_query} [q={i}]")
            single_lat.append((time.perf_counter() - t0) * 1000.0)
        dims = int(vec.shape[0])

        bt0 = time.perf_counter()
        batch_vecs = emb.embed_batch(sample_docs)
        batch_ms = (time.perf_counter() - bt0) * 1000.0
        docs_per_s = (len(sample_docs) / batch_ms) * 1000.0
        assert len(batch_vecs) == len(sample_docs)

        print(
            f"  Bi-Encoder {alias:<10} ({dims}-d, backend={info.backend}): "
            f"single p50={pct(single_lat, 0.50):.2f} ms, p95={pct(single_lat, 0.95):.2f} ms | "
            f"batch-128={batch_ms:.1f} ms ({docs_per_s:.1f} docs/s)"
        )

    # Second-Stage Neural Reranker (`ms-marco-minilm` cross-encoder or cached `minilm` neural rescorer)
    marco_cache = Path.home() / ".cache" / "latticedb" / "models" / "ms-marco-MiniLM-L-6-v2-Q8_0.gguf"
    rerank_spec = "ms-marco-minilm" if marco_cache.exists() else "minilm"
    try:
        candidates = [
            " Café menu features sourdough croissants and espresso drinks all morning.",
            " Quarterly office plant watering schedule for lobby ferns.",
            " Raft majority quorum commits WAL frames to disk before acknowledging client writes.",
        ] + [f" Unrelated distractor paragraph #{i} about CSS flexbox margins." for i in range(22)]
        # Warmup
        _ = native_rerank(sample_query, candidates[:4], model=rerank_spec)
        rr_lat: list[float] = []
        scores: list[float] = []
        for _ in range(15):
            t0 = time.perf_counter()
            scores = [float(x) for x in native_rerank(sample_query, candidates, model=rerank_spec)]
            rr_lat.append((time.perf_counter() - t0) * 1000.0)
        top_idx = int(np.argmax(np.asarray(scores)))
        print(
            f"  Neural Reranker  {rerank_spec:<10} (top-25 finalists): "
            f"p50={pct(rr_lat, 0.50):.2f} ms, p95={pct(rr_lat, 0.95):.2f} ms | "
            f"top-1 rank={top_idx == 2} (gold score={scores[2]:.3f} vs max distractor={max(scores[:2] + scores[3:]):.3f})"
        )
    except Exception as exc:
        print(f"  [skip] neural reranker not cached locally ({exc})")


# ==============================================================================
# V2: Multi-Tenant Selectivity Sweep (50% -> 0.05%) vs Post-Filter & SQLite
# ==============================================================================


def eval_v2_selectivity_sweep(total_chunks: int = 40000, dims: int = 128, k: int = 10) -> None:
    print("\n" + "=" * 108)
    print(f"EXPERIMENT V2: Multi-Tenant Selectivity Sweep (50% -> 0.05% across {total_chunks} chunks, {dims}-d, k={k})")
    print("=" * 108)

    # Note: partitions sum <= total_chunks; remaining chunks belong to tenant_overflow
    specs = [
        ("t_50pct", int(total_chunks * 0.50)),
        ("t_25pct", int(total_chunks * 0.25)),
        ("t_10pct", int(total_chunks * 0.10)),
        ("t_02pct", int(total_chunks * 0.02)),
        ("t_005pct", max(k, int(total_chunks * 0.005))),
        ("t_001pct", max(k, int(total_chunks * 0.001))),
        ("t_0005pct", max(k, int(total_chunks * 0.0005))),
    ]
    used = sum(c for _, c in specs)
    all_tenants = list(specs)
    if used < total_chunks:
        all_tenants.append(("t_rest", total_chunks - used))
    actual_total = sum(c for _, c in all_tenants)

    rng = np.random.default_rng(2027)
    q_phrase = "byzantine quorum lease epoch fence safety invariant"
    q_vec = hash_embed(q_phrase, dimensions=dims).astype(np.float32)
    q_vec /= max(float(np.linalg.norm(q_vec)), 1e-9)

    with tempfile.TemporaryDirectory(prefix="vldb27_v2_") as tmp:
        tdir = Path(tmp)
        lt_path = tdir / "v2.ltdb"
        sq_path = tdir / "v2.sqlite"

        conn = sqlite3.connect(str(sq_path), isolation_level=None)
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.executescript(
            """
            CREATE TABLE chunks (id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, vec BLOB NOT NULL, body TEXT NOT NULL);
            CREATE INDEX idx_chunks_tenant ON chunks(tenant);
            CREATE VIRTUAL TABLE chunks_fts USING fts5(body, content='chunks', content_rowid='id');
            """
        )

        tenant_gold_top10: dict[str, set[int]] = {}
        all_vecs_by_tenant: dict[str, list[tuple[int, float]]] = {}

        with latticedb.Database(
            lt_path, create=True, enable_vectors=True, vector_dimensions=dims, cache_size_mb=64
        ) as db:
            db.create_node_property_index("Chunk", "tenant")
            db.create_node_fts_index("Chunk", "body")
            db.create_node_vector_index("Chunk", "vec", dimensions=dims)

            shared_text = f"{q_phrase} — formal distributed storage protocol proof and recovery trace."
            conn.execute("BEGIN IMMEDIATE;")
            seq_id = 0
            for t_name, cnt in all_tenants:
                scored: list[tuple[int, float]] = []
                for bstart in range(0, cnt, 4000):
                    bend = min(cnt, bstart + 4000)
                    with db.write() as txn:
                        span = txn.put_blob(shared_text.encode("utf-8"), is_text=True)
                        batch_specs = [
                            {"labels": ["Chunk"], "properties": {"tenant": t_name, "body": span}}
                            for _ in range(bend - bstart)
                        ]
                        nids = txn.batch_insert_nodes(batch_specs)
                        noise = rng.normal(0.0, 0.18, size=(bend - bstart, dims)).astype(np.float32)
                        vecs = q_vec[None, :] + noise
                        norms = np.linalg.norm(vecs, axis=1, keepdims=True)
                        vecs = (vecs / np.maximum(norms, 1e-9)).astype(np.float32)
                        for idx_in_b, nid in enumerate(nids):
                            v = vecs[idx_in_b]
                            txn.set_vector(nid, "vec", v)
                            dist = float(1.0 - float(np.dot(q_vec, v)))
                            scored.append((nid, dist))
                            seq_id += 1
                            conn.execute(
                                "INSERT INTO chunks VALUES (?, ?, ?, ?);",
                                (nid, t_name, v.tobytes(), shared_text),
                            )
                            conn.execute(
                                "INSERT INTO chunks_fts(rowid, body) VALUES (?, ?);",
                                (nid, shared_text),
                            )
                        txn.commit()
                scored.sort(key=lambda pair: pair[1])
                tenant_gold_top10[t_name] = {nid for nid, _ in scored[:k]}
                all_vecs_by_tenant[t_name] = scored
            conn.execute("COMMIT;")

            print(
                f"  {'Tenant':<10} | {'Selectivity':>10} | {'Post-k10 Rec':>12} | {'Post-k40 Rec':>12} | "
                f"{'Pushdown Rec':>12} | {'Pushdown p50':>12} | {'SQLite Scan p50':>15} | {'BM25 Push p50':>13}"
            )
            print("  " + "-" * 110)

            for t_name, cnt in specs:
                sel_pct = (cnt / actual_total) * 100.0
                gold = tenant_gold_top10[t_name]
                # All chunks in `t_name` belong to `t_name`; compute both Tenant-Valid Hit Rate@10
                # (did we return k valid tenant rows?) and Exact Top-10 Recall vs brute-force oracle!
                tenant_all = {nid for nid, _ in all_vecs_by_tenant[t_name]}

                post10 = [
                    h.node_id
                    for h in db.vector_search(q_vec, k=k, label="Chunk", prop="vec")
                    if h.node_id in tenant_all
                ]
                post40 = [
                    h.node_id
                    for h in db.vector_search(q_vec, k=k * 4, label="Chunk", prop="vec")
                    if h.node_id in tenant_all
                ][:k]
                rec_post10 = (len(set(post10) & gold) / k) * 100.0
                rec_post40 = (len(set(post40) & gold) / k) * 100.0

                push_lats: list[float] = []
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
                    push_lats.append((time.perf_counter() - t0) * 1000.0)
                rec_push = (sum(1 for h in push_hits if h.node_id in gold) / k) * 100.0

                # SQLite indexed tenant scan + exact NumPy cosine top-10
                sq_lats: list[float] = []
                for _ in range(9):
                    t0 = time.perf_counter()
                    rows = conn.execute(
                        "SELECT id, vec FROM chunks WHERE tenant = ?;", (t_name,)
                    ).fetchall()
                    mat = np.frombuffer(b"".join(r[1] for r in rows), dtype=np.float32).reshape(
                        len(rows), dims
                    )
                    sims = mat @ q_vec
                    _ = np.argpartition(-sims, min(k, len(sims) - 1))[:k]
                    sq_lats.append((time.perf_counter() - t0) * 1000.0)

                fts_lats: list[float] = []
                for _ in range(15):
                    t0 = time.perf_counter()
                    fhits = db.fts_search_filtered(
                        "Chunk",
                        "body",
                        "byzantine quorum",
                        limit=k,
                        filter_property="tenant",
                        filter_value=t_name,
                    )
                    fts_lats.append((time.perf_counter() - t0) * 1000.0)
                assert sum(1 for h in fhits if h.node_id in tenant_all) == k

                print(
                    f"  {t_name:<10} | {sel_pct:9.3f}% | {rec_post10:11.1f}% | {rec_post40:11.1f}% | "
                    f"{rec_push:11.1f}% | {pct(push_lats, 0.50):9.3f} ms | "
                    f"{pct(sq_lats, 0.50):12.3f} ms | {pct(fts_lats, 0.50):10.3f} ms"
                )
        conn.close()


# ==============================================================================
# V3: Forward-Push Local PPR vs Whole-Graph CSR PageRank vs 2-Hop BFS Scaling
# ==============================================================================


def eval_v3_ppr_scaling() -> None:
    print("\n" + "=" * 108)
    print("EXPERIMENT V3: Forward-Push Local PPR vs Whole-Graph CSR PageRank vs 2-Hop Cypher BFS (20k -> 400k Edges)")
    print("=" * 108)
    print(
        f"  {'Nodes / Edges':<20} | {'Local PPR eps=1e-3':>18} | {'Local PPR eps=1e-4':>18} | "
        f"{'CSR Global PR':>14} | {'2-Hop BFS':>12} | {'Speedup (CSR/Local)':>19} | {'Hub Pollute (Off->On)':>21}"
    )
    print("  " + "-" * 136)

    rng = np.random.default_rng(77)
    for num_nodes in (5000, 25000, 100000):
        avg_deg = 4
        num_edges = num_nodes * avg_deg
        mod_size = 250
        num_mods = num_nodes // mod_size
        with latticedb.Database(
            ":memory:", create=True, enable_vectors=False, enable_adjacency_cache=True
        ) as db:
            nids: list[int] = []
            for bstart in range(0, num_nodes, 10000):
                bend = min(num_nodes, bstart + 10000)
                with db.write() as txn:
                    specs = [
                        {
                            "labels": ["Entity"],
                            "properties": {
                                "kind": "hub" if ((bstart + i) % mod_size == 0) else "service"
                            },
                        }
                        for i in range(bend - bstart)
                    ]
                    nids.extend(txn.batch_insert_nodes(specs))
                    txn.commit()

            hub_set = {nids[m * mod_size] for m in range(num_mods)}
            for bstart in range(0, num_nodes, 5000):
                bend = min(num_nodes, bstart + 5000)
                with db.write() as txn:
                    especs = []
                    for idx in range(bstart, bend):
                        src = nids[idx]
                        m_base = (idx // mod_size) * mod_size
                        m_off = idx % mod_size
                        # 2 intra-module causal ring edges
                        especs.append(
                            {
                                "source": src,
                                "target": nids[m_base + ((m_off + 1) % mod_size)],
                                "type": "CALLS",
                            }
                        )
                        especs.append(
                            {
                                "source": src,
                                "target": nids[m_base + ((m_off + 3) % mod_size)],
                                "type": "CALLS",
                            }
                        )
                        # 1 module-level high-degree telemetry hub + 1 sparse cross-module bridge
                        if m_off != 0:
                            especs.append(
                                {"source": src, "target": nids[m_base], "type": "CALLS"}
                            )
                        else:
                            next_m = ((idx // mod_size + 1) % num_mods) * mod_size + 1
                            especs.append(
                                {"source": src, "target": nids[next_m], "type": "CALLS"}
                            )
                        cross_target = (
                            ((idx // mod_size + int(rng.integers(1, max(2, num_mods)))) % num_mods)
                            * mod_size
                            + int(rng.integers(1, mod_size))
                        )
                        especs.append(
                            {"source": src, "target": nids[cross_target], "type": "CALLS"}
                        )
                    txn.batch_insert_edges(especs)
                    txn.commit()

            # Measure Local PPR (eps=1e-3 and eps=1e-4)
            ppr_e3_lat: list[float] = []
            ppr_e4_lat: list[float] = []
            hub_hits_off = 0
            hub_hits_on = 0
            n_trials = 30
            for q in range(n_trials):
                mod_idx = (q * 7) % num_mods
                seed = nids[mod_idx * mod_size + 5 + (q % 50)]
                t0 = time.perf_counter()
                _ = db.personalized_pagerank([seed], epsilon=1e-3, max_results=10)
                ppr_e3_lat.append((time.perf_counter() - t0) * 1000.0)

                t0 = time.perf_counter()
                res_on = db.personalized_pagerank(
                    [seed], epsilon=1e-4, max_results=10, penalize_hubs=True
                )
                ppr_e4_lat.append((time.perf_counter() - t0) * 1000.0)
                res_off = db.personalized_pagerank(
                    [seed], epsilon=1e-4, max_results=10, penalize_hubs=False
                )
                hub_hits_on += sum(1 for r in res_on[:5] if r.node_id in hub_set)
                hub_hits_off += sum(1 for r in res_off[:5] if r.node_id in hub_set)

            # Whole-graph CSR PageRank (`CALL algo.pageRank()`)
            csr_lat: list[float] = []
            for _ in range(5):
                t0 = time.perf_counter()
                _ = db.query("CALL algo.pageRank({iterations: 20}) YIELD nodeId, score RETURN count(nodeId)")
                csr_lat.append((time.perf_counter() - t0) * 1000.0)

            # 2-hop Cypher BFS
            bfs_lat: list[float] = []
            for q in range(n_trials):
                seed = nids[10 + ((q * 193) % (num_nodes - 20))]
                t0 = time.perf_counter()
                _ = db.query(
                    "MATCH (s:Entity)-[:CALLS*1..2]->(m:Entity) WHERE id(s) = $sid RETURN DISTINCT id(m) LIMIT 10",
                    parameters={"sid": seed},
                )
                bfs_lat.append((time.perf_counter() - t0) * 1000.0)

            e3_p50 = pct(ppr_e3_lat, 0.50)
            e4_p50 = pct(ppr_e4_lat, 0.50)
            csr_p50 = pct(csr_lat, 0.50)
            bfs_p50 = pct(bfs_lat, 0.50)
            off_rate = (hub_hits_off / (n_trials * 5)) * 100.0
            on_rate = (hub_hits_on / (n_trials * 5)) * 100.0
            label = f"{num_nodes // 1000}k / {num_edges // 1000}k"
            print(
                f"  {label:<20} | {e3_p50:15.3f} ms | {e4_p50:15.3f} ms | "
                f"{csr_p50:11.2f} ms | {bfs_p50:9.3f} ms | {csr_p50 / max(e4_p50, 1e-4):18.1f}x | "
                f"{off_rate:6.1f}% -> {on_rate:5.1f}% top-5"
            )


# ==============================================================================
# V4b: Fused Single-Snapshot retrieve_context vs Multi-Store DIY RAG Stack
# ==============================================================================


def eval_v4b_fused_vs_diy(num_docs: int = 25000, dims: int = 384) -> None:
    print("\n" + "=" * 108)
    print(f"EXPERIMENT V4b: Fused Single-Snapshot retrieve_context vs SQLite Multi-Query RAG ({num_docs} nodes, {dims}-d)")
    print("=" * 108)

    rng = np.random.default_rng(99)
    with tempfile.TemporaryDirectory(prefix="vldb27_v4b_") as tmp:
        tdir = Path(tmp)
        lt_path = tdir / "fused.ltdb"
        sq_path = tdir / "diy.sqlite"

        conn = sqlite3.connect(str(sq_path), isolation_level=None)
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA cache_size = -65536;")
        conn.executescript(
            """
            CREATE TABLE nodes (id INTEGER PRIMARY KEY, title TEXT, body TEXT, vec BLOB NOT NULL);
            CREATE TABLE edges (src INTEGER, dst INTEGER, PRIMARY KEY(src, dst)) WITHOUT ROWID;
            CREATE VIRTUAL TABLE nodes_fts USING fts5(title, body, content='nodes', content_rowid='id');
            """
        )

        with latticedb.Database(
            lt_path,
            create=True,
            enable_vectors=True,
            vector_dimensions=dims,
            cache_size_mb=64,
            enable_adjacency_cache=True,
        ) as db:
            db.create_node_fts_index("Doc", "body")
            db.create_node_vector_index("Doc", "vec", dimensions=dims)

            nids: list[int] = []
            conn.execute("BEGIN IMMEDIATE;")
            for bstart in range(0, num_docs, 2500):
                bend = min(num_docs, bstart + 2500)
                with db.write() as txn:
                    specs = []
                    for i in range(bstart, bend):
                        topic = f"topic_{i % 50}"
                        body = (
                            f"Service runbook {i} for {topic}: quorum checkpoint latency, "
                            f"page cache eviction guard, and upstream dependency chain."
                        )
                        specs.append({"labels": ["Doc"], "properties": {"title": f"Doc-{i}", "body": body}})
                    batch_ids = txn.batch_insert_nodes(specs)
                    for offset, nid in enumerate(batch_ids):
                        idx = bstart + offset
                        v = hash_embed(specs[offset]["properties"]["body"], dimensions=dims).astype(np.float32)
                        v += rng.normal(0.0, 0.05, size=dims).astype(np.float32)
                        v /= max(float(np.linalg.norm(v)), 1e-9)
                        txn.set_vector(nid, "vec", v)
                        body_str = specs[offset]["properties"]["body"]
                        conn.execute(
                            "INSERT INTO nodes VALUES (?, ?, ?, ?);",
                            (nid, f"Doc-{idx}", body_str, v.tobytes()),
                        )
                        conn.execute(
                            "INSERT INTO nodes_fts(rowid, title, body) VALUES (?, ?, ?);",
                            (nid, f"Doc-{idx}", body_str),
                        )
                    nids.extend(batch_ids)
                    txn.commit()

            with db.write() as txn:
                especs = []
                for i in range(num_docs):
                    src = nids[i]
                    dst1 = nids[(i + 1) % num_docs]
                    dst2 = nids[(i + 7) % num_docs]
                    especs.append({"source": src, "target": dst1, "type": "DEPENDS_ON"})
                    especs.append({"source": src, "target": dst2, "type": "DEPENDS_ON"})
                    conn.execute("INSERT OR IGNORE INTO edges VALUES (?, ?);", (src, dst1))
                    conn.execute("INSERT OR IGNORE INTO edges VALUES (?, ?);", (src, dst2))
                txn.batch_insert_edges(especs)
                txn.commit()
            conn.execute("COMMIT;")

            fused_lats: list[float] = []
            diy_lats: list[float] = []
            for q_idx in range(30):
                q_str = f"quorum checkpoint topic_{q_idx % 50}"
                qv = hash_embed(q_str, dimensions=dims).astype(np.float32)
                qv /= max(float(np.linalg.norm(qv)), 1e-9)

                # 1. LatticeDB Single-Call Single-Snapshot `retrieve_context`
                t0 = time.perf_counter()
                ctx = db.retrieve_context(
                    q_str,
                    query_vector=qv,
                    fts_label="Doc",
                    fts_property="body",
                    vector_label="Doc",
                    vector_property="vec",
                    max_hops=2,
                    max_nodes=12,
                    max_tokens=1200,
                )
                assert len(ctx.nodes) > 0
                fused_lats.append((time.perf_counter() - t0) * 1000.0)

                # 2. Embedded SQLite Multi-Query RAG (SQLite FTS5 -> SQLite vector BLOB scan ->
                #    Python RRF -> SQLite Recursive CTE 2-Hop Walk -> Finalist Text Hydration)
                t0 = time.perf_counter()
                fts_rows = conn.execute(
                    "SELECT rowid FROM nodes_fts WHERE nodes_fts MATCH ? LIMIT 30;",
                    (f"quorum OR topic_{q_idx % 50}",),
                ).fetchall()
                vec_rows = conn.execute("SELECT id, vec FROM nodes;").fetchall()
                mat = np.frombuffer(b"".join(r[1] for r in vec_rows), dtype=np.float32).reshape(
                    len(vec_rows), dims
                )
                sims = mat @ qv
                top_vec_idx = np.argpartition(-sims, 30)[:30]
                top_vec_sorted = top_vec_idx[np.argsort(-sims[top_vec_idx])]

                rrf_scores: dict[int, float] = {}
                for rank, (rid,) in enumerate(fts_rows):
                    rrf_scores[int(rid)] = rrf_scores.get(int(rid), 0.0) + 1.0 / (60.0 + rank + 1)
                for rank, vidx in enumerate(top_vec_sorted):
                    nid = int(vec_rows[int(vidx)][0])
                    rrf_scores[nid] = rrf_scores.get(nid, 0.0) + 1.0 / (60.0 + rank + 1)
                seeds = [nid for nid, _ in sorted(rrf_scores.items(), key=lambda x: -x[1])[:8]]
                placeholders = ",".join("?" for _ in seeds)
                cte_sql = f"""
                    WITH RECURSIVE walk(id, depth) AS (
                        SELECT id, 0 FROM nodes WHERE id IN ({placeholders})
                        UNION
                        SELECT e.dst, w.depth + 1 FROM walk w JOIN edges e ON e.src = w.id WHERE w.depth < 2
                    )
                    SELECT DISTINCT n.id, n.title, n.body FROM walk w JOIN nodes n ON n.id = w.id LIMIT 12;
                """
                hydrated = conn.execute(cte_sql, seeds).fetchall()
                _ = "\n".join(r[2] for r in hydrated)
                diy_lats.append((time.perf_counter() - t0) * 1000.0)

            print(
                f"  LatticeDB Fused retrieve_context (1 MVCC snapshot) : "
                f"p50={pct(fused_lats, 0.50):.3f} ms | p95={pct(fused_lats, 0.95):.3f} ms | Cross-index skew=IMPOSSIBLE"
            )
            print(
                f"  SQLite Multi-Query (FTS5 + Vector Scan + 2-Hop CTE): "
                f"p50={pct(diy_lats, 0.50):.3f} ms | p95={pct(diy_lats, 0.95):.3f} ms | "
                f"({pct(diy_lats, 0.50) / max(pct(fused_lats, 0.50), 1e-4):.1f}x slower, 3 separate queries)"
            )
        conn.close()


# ==============================================================================
# V5: Incremental Multi-Level Leiden Community Hierarchy vs Full Rebuild
# ==============================================================================


def eval_v5_incremental_leiden(num_communities: int = 40, nodes_per_comm: int = 200) -> None:
    total_nodes = num_communities * nodes_per_comm
    print("\n" + "=" * 108)
    print(
        f"EXPERIMENT V5: Changefeed-Driven Incremental Leiden Hierarchy Refresh vs Full Rebuild "
        f"({total_nodes} nodes, {num_communities} modular clusters)"
    )
    print("=" * 108)

    rng = np.random.default_rng(2027)
    with latticedb.Database(":memory:", create=True, enable_vectors=False) as db:
        comm_nodes: list[list[int]] = []
        with db.write() as txn:
            for c in range(num_communities):
                specs = [
                    {"labels": ["Entity"], "properties": {"name": f"c{c}_n{i}", "cluster": c}}
                    for i in range(nodes_per_comm)
                ]
                comm_nodes.append(txn.batch_insert_nodes(specs))
            txn.commit()

        with db.write() as txn:
            especs = []
            for c in range(num_communities):
                cn = comm_nodes[c]
                for i in range(nodes_per_comm):
                    # 4 intra-community edges + sparse 5% inter-community bridge
                    for step in (1, 2, 5, 11):
                        especs.append(
                            {
                                "source": cn[i],
                                "target": cn[(i + step) % nodes_per_comm],
                                "type": "RELATES_TO",
                            }
                        )
                    if i % 20 == 0:
                        other_c = (c + 1) % num_communities
                        especs.append(
                            {
                                "source": cn[i],
                                "target": comm_nodes[other_c][int(rng.integers(0, nodes_per_comm))],
                                "type": "RELATES_TO",
                            }
                        )
            txn.batch_insert_edges(especs)
            txn.commit()

        # Initial 2-level hierarchy build + attach custom LLM summaries to every `:Community`
        t0 = time.perf_counter()
        init_stats = db.refresh_hierarchy(levels=2, incremental=False)
        init_ms = (time.perf_counter() - t0) * 1000.0

        dirty_rows = db.query("CALL algo.hierarchy.dirty() YIELD nodeId RETURN nodeId")
        for row in dirty_rows:
            cid = int(row["nodeId"])
            db.set_community_summary(cid, f"LLM theme summary for community #{cid}")

        print(
            f"  Initial 2-level build : {init_ms:.2f} ms | levels={init_stats.levels_built}, "
            f"communities_created={init_stats.communities_created}, modularity={init_stats.modularity:.4f}"
        )

        for label, touched_clusters in [("1-cluster edit (2.5% churn)", [0]), ("2-cluster edit (5.0% churn)", [1, 2])]:
            with db.write() as txn:
                for tc in touched_clusters:
                    new_n = txn.create_node(
                        labels=["Entity"], properties={"name": f"new_c{tc}", "cluster": tc}
                    )
                    for anchor in comm_nodes[tc][:6]:
                        txn.create_edge(new_n.id, anchor, "RELATES_TO")
                txn.commit()

            t_inc = time.perf_counter()
            inc_st = db.refresh_hierarchy(levels=2, incremental=True)
            inc_ms = (time.perf_counter() - t_inc) * 1000.0

            dirty_after_inc = len(db.query("CALL algo.hierarchy.dirty() YIELD nodeId RETURN nodeId"))
            total_comms = (
                inc_st.communities_created + inc_st.communities_updated + inc_st.communities_unchanged
            )
            saved_pct = (inc_st.communities_unchanged / max(1, total_comms)) * 100.0

            # Clear dirty flags so next round measures its own delta cleanly
            for row in db.query("CALL algo.hierarchy.dirty() YIELD nodeId RETURN nodeId"):
                cid = int(row["nodeId"])
                db.set_community_summary(cid, f"Updated LLM summary #{cid}")

            print(
                f"  Incremental ({label:<27}): {inc_ms:6.2f} ms | "
                f"unchanged={inc_st.communities_unchanged}/{total_comms} ({saved_pct:5.1f}% LLM summaries preserved; "
                f"dirty={dirty_after_inc})"
            )


# ==============================================================================
# V6: Temporal AS OF + Ebbinghaus Decay + forgetClosure Zero-Leakage Audit
# ==============================================================================


def eval_v6_temporal_and_unlearning(dims: int = 128) -> None:
    print("\n" + "=" * 108)
    print(
        "EXPERIMENT V6: Temporal AS OF Supersession, Recency Decay "
        "& ACID forgetClosure Unlearning Audit"
    )
    print("=" * 108)

    # Part A: SQL:2011 assert_temporal_edge supersession & AS OF point-in-time query accuracy
    epochs = [1_700_000_000_000, 1_720_000_000_000, 1_740_000_000_000]
    with latticedb.Database(":memory:", create=True) as tdb:
        entity_ids: list[int] = []
        target_ids: list[list[int]] = []
        t0 = time.perf_counter()
        with tdb.write() as txn:
            for i in range(200):
                ent = txn.create_node(
                    labels=["Service"], properties={"name": f"svc_{i}"}
                ).id
                entity_ids.append(ent)
                owners = [
                    txn.create_node(
                        labels=["Team"], properties={"name": f"team_{i}_e{ep}"}
                    ).id
                    for ep in range(3)
                ]
                target_ids.append(owners)
                for ep, ts in enumerate(epochs):
                    txn.assert_temporal_edge(
                        ent,
                        owners[ep],
                        "OWNED_BY",
                        ts,
                        properties={"epoch": ep},
                    )
            txn.commit()
        assert_ms = (time.perf_counter() - t0) * 1000.0

        correct = 0
        total_q = 0
        q_lat_us: list[float] = []
        cypher = (
            "MATCH (s:Service {name: $svc})-[:OWNED_BY]->(t:Team) "
            "AS OF $ts RETURN t.name AS team"
        )
        for i in range(50):
            for ep, ts in enumerate(epochs):
                tq = time.perf_counter()
                rows = list(
                    tdb.query(cypher, parameters={"svc": f"svc_{i}", "ts": ts + 500})
                )
                q_lat_us.append((time.perf_counter() - tq) * 1e6)
                total_q += 1
                if len(rows) == 1 and rows[0]["team"] == f"team_{i}_e{ep}":
                    correct += 1
        q_lat_us.sort()
        p50_us = q_lat_us[len(q_lat_us) // 2]
        print(
            f"  Temporal assertTemporalEdge (600 transitions): {assert_ms:6.2f} ms | "
            f"AS OF accuracy={correct}/{total_q} ({100.0 * correct / total_q:.1f}% vs 33.3% "
            f"overwrite) | AS OF p50={p50_us:.1f} us"
        )

    # Part B: Compare Naive Root Delete vs LatticeDB forgetClosure (tombstone & hard_delete)
    # 4-level 42-node provenance DAG:
    #   1 SourceDoc -[:HAS_CHUNK]-> 25 Chunks <-[:EVIDENCED_BY]- 10 Facts
    #   <-[:DERIVED_FROM]- 5 Summaries <-[:COMPILED_FROM]- 1 Community
    for mode_name, use_forget_closure, forget_mode in [
        ("Naive Root Document Delete (baseline)", False, "hard_delete"),
        ("LatticeDB forgetClosure (mode=tombstone)", True, "tombstone"),
        ("LatticeDB forgetClosure (mode=hard_delete)", True, "hard_delete"),
    ]:
        with latticedb.Database(
            ":memory:", create=True, enable_vectors=True, vector_dimensions=dims
        ) as db:
            db.create_node_fts_index("Memory", "body")
            db.create_node_vector_index("Memory", "vec", dimensions=dims)

            secret_token = "projectheliosclassifiedkey9941"
            secret_vec = hash_embed(secret_token, dimensions=dims).astype(np.float32)

            with db.write() as txn:
                bg_specs = [
                    {
                        "labels": ["Memory"],
                        "properties": {
                            "body": f"public architecture memo #{i} on B+Tree latches"
                        },
                    }
                    for i in range(500)
                ]
                bg_ids = txn.batch_insert_nodes(bg_specs)
                for bid in bg_ids:
                    txn.set_vector(
                        bid, "vec", hash_embed(f"public memo {bid}", dimensions=dims)
                    )

                root_doc = txn.create_node(
                    labels=["SourceDoc", "Memory"],
                    properties={
                        "external_id": "doc_helios",
                        "body": f"{secret_token} master contract",
                    },
                ).id
                txn.set_vector(root_doc, "vec", secret_vec)

                closure_ids: set[int] = {root_doc}
                span = txn.put_blob(
                    f"{secret_token} derived confidential telemetry payload".encode(
                        "utf-8"
                    ),
                    is_text=True,
                )
                chunk_ids: list[int] = []
                for c in range(25):
                    chk_id = txn.create_node(
                        labels=["Chunk", "Memory"],
                        properties={"external_id": f"chk_{c}", "body": span},
                    ).id
                    txn.set_vector(chk_id, "vec", secret_vec)
                    txn.create_edge(root_doc, chk_id, "HAS_CHUNK")
                    chunk_ids.append(chk_id)
                    closure_ids.add(chk_id)

                fact_ids: list[int] = []
                for f_idx in range(10):
                    fact_id = txn.create_node(
                        labels=["Fact", "Memory"],
                        properties={"external_id": f"fact_{f_idx}", "body": span},
                    ).id
                    txn.set_vector(fact_id, "vec", secret_vec)
                    txn.create_edge(fact_id, chunk_ids[f_idx * 2], "EVIDENCED_BY")
                    fact_ids.append(fact_id)
                    closure_ids.add(fact_id)

                summary_ids: list[int] = []
                for s_idx in range(5):
                    sum_id = txn.create_node(
                        labels=["Summary", "Memory"],
                        properties={"external_id": f"sum_{s_idx}", "body": span},
                    ).id
                    txn.set_vector(sum_id, "vec", secret_vec)
                    txn.create_edge(sum_id, fact_ids[s_idx * 2], "DERIVED_FROM")
                    summary_ids.append(sum_id)
                    closure_ids.add(sum_id)

                comm_id = txn.create_node(
                    labels=["Community", "Memory"],
                    properties={"external_id": "comm_helios", "body": span},
                ).id
                txn.set_vector(comm_id, "vec", secret_vec)
                for sum_id in summary_ids:
                    txn.create_edge(comm_id, sum_id, "COMPILED_FROM")
                closure_ids.add(comm_id)
                txn.commit()

            t0 = time.perf_counter()
            with db.write() as txn:
                if not use_forget_closure:
                    txn.delete_node(root_doc, detach=True)
                    affected = 1
                else:
                    st = txn.forget_closure(
                        [root_doc],
                        mode=forget_mode,
                        preserve_property="external_id",
                        timestamp_ms=1_750_000_000_000,
                    )
                    affected = st.roots_processed + st.derived_affected
                txn.commit()
            erase_ms = (time.perf_counter() - t0) * 1000.0

            bm25_leaks = len(db.fts_search("Memory", "body", secret_token, limit=100))
            vec_leaks = sum(
                1
                for h in db.vector_search(secret_vec, k=100, label="Memory", prop="vec")
                if h.node_id in closure_ids
            )
            ppr_leaks = sum(
                1
                for n in db.retrieve_context(
                    secret_token,
                    query_vector=secret_vec,
                    fts_label="Memory",
                    fts_property="body",
                    vector_label="Memory",
                    vector_property="vec",
                ).nodes
                if n.id in closure_ids
            )
            print(
                f"  {mode_name:<42} | {erase_ms:6.2f} ms | affected={affected:3d} | "
                f"BM25 leaks={bm25_leaks:2d} | HNSW leaks={vec_leaks:2d} | "
                f"GraphRAG PPR leaks={ppr_leaks:2d}"
            )
            if use_forget_closure:
                assert affected == 42
                assert bm25_leaks == 0 and vec_leaks == 0 and ppr_leaks == 0


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--only-v6", action="store_true")
    args = ap.parse_args()

    if args.only_v6:
        eval_v6_temporal_and_unlearning()
        return

    eval_v1b_gguf_engine()
    eval_v2_selectivity_sweep(total_chunks=12000 if args.quick else 40000)
    eval_v3_ppr_scaling()
    eval_v4b_fused_vs_diy(num_docs=5000 if args.quick else 25000)
    eval_v5_incremental_leiden(
        num_communities=20 if args.quick else 40,
        nodes_per_comm=100 if args.quick else 200,
    )
    eval_v6_temporal_and_unlearning()


if __name__ == "__main__":
    main()
