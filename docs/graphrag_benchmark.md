# Multi-Hop GraphRAG vs Flat RAG Accuracy & Latency Benchmark

Reproducible head-to-head evaluation comparing flat lexical, flat vector, and flat hybrid retrieval against **LatticeDB's single-file embedded GraphRAG engine** (`tx.resolve_entity` + `db.retrieve_context`) under an identical node and prompt-token budget.

| Parameter | Value |
|---|---|
| **Engine Version** | LatticeDB `0.23.0` (`liblattice` C ABI via Python `ctypes`) |
| **Environment** | `Darwin 25.5.0 (arm64), Python 3.14.3` |
| **Corpus Size** | **312 nodes** (300 `:Note` documents + 12 canonical `:System` entities) & **228 typed edges** |
| **Evaluation Queries** | **48 multi-hop queries** across 4 failure modes of flat RAG (12 queries/category) |
| **Retrieval Budget** | **`k = 5` nodes** / **`max_tokens = 600` tokens** enforced identically across all 4 strategies |
| **Timing Methodology** | 5 timed passes over all 48 queries (240 timed queries/strategy after warmup) |

## Why Flat RAG Breaks on Connected & Evolving Knowledge

Standard chunk-and-embed RAG ranks isolated text chunks independently by query similarity. In production engineering, incident response, and agent memory workloads, required evidence is routinely split across connected records that **share zero vocabulary or embedding similarity with the user's question**:

1. **2-Hop Causal Incident Chains (`Note A -> Note B -> Note C`):** Question asks *"Which principal engineering lead owns the service that triggered the billing double-charge outage?"* `Note A` links the outage to `ledger-reconciler`; `Note B` maps `ledger-reconciler` to `Squad Meridian`; `Note C` records `Priya Nair` as lead of `Squad Meridian`. `Note B` and `Note C` share zero terms with *"billing double-charge outage"*, while comms/postmortem distractors repeat the outage keywords.
2. **3-Hop Dependency & Governance Chains (`Workflow -> Worker -> Datastore Policy`):** Compliance mandates attach to backing storage clusters two hops downstream of user-facing workflows.
3. **Entity Alias & Typo Fragmentation (`resolve_entity`):** Field reports cite `PG-16` or `K8s` while remediation runbooks contain `PosgreSQL` or `Kubernets` typos with disjoint sysctl/config terminology.
4. **Temporal Supersession (`AS OF`):** Configuration policies evolve across 2024, 2025, and 2026 validity intervals (`[valid_from, valid_to)`). Time-unaware flat retrieval fills the top-`k` window with superseded or newer 2026 memos sharing identical keywords.

## Overall Results — Deterministic Offline `hash_embed` (128-d)

| Retrieval Strategy | Gold Evidence Recall | All-Hop Complete Answerability | Mean Budget Used | Latency p50 | Latency p95 |
|---|---:|---:|---:|---:|---:|
| 1. BM25 Lexical Only (`db.fts_search`) | **51.4%** | **8.3%** | 359 tok | 0.03 ms | 0.04 ms |
| 2. Vector Search Only (`db.vector_search`, `hash`) | **40.3%** | **4.2%** | 374 tok | 0.07 ms | 0.07 ms |
| 3. Flat Hybrid (`BM25 + Vector RRF`, no graph) | **45.5%** | **2.1%** | 366 tok | 0.11 ms | 0.12 ms |
| 4. LatticeDB GraphRAG (`db.retrieve_context`) | **91.7%** | **91.7%** | 210 tok | 0.13 ms | 0.14 ms |

### Breakdown by Challenge Category (Deterministic Offline `hash_embed` (128-d))

Values show **`Gold Evidence Recall %` / `All-Hop Complete Answerability %`** under `k = 5`, `max_tokens = 600`:

| Category (12 queries each) | BM25 Only | Vector Only | Flat Hybrid (RRF) | LatticeDB GraphRAG |
|---|---:|---:|---:|---:|
| **2-Hop Causal Chains** | 47.2% / 0.0% | 27.8% / 0.0% | 38.9% / 0.0% | **66.7% / 66.7%** |
| **3-Hop Dependency & Governance** | 41.7% / 0.0% | 41.7% / 0.0% | 47.2% / 0.0% | **100.0% / 100.0%** |
| **Entity Alias & Typo Resolution** | 66.7% / 33.3% | 41.7% / 16.7% | 45.8% / 8.3% | **100.0% / 100.0%** |
| **Temporal Supersession (AS OF)** | 50.0% / 0.0% | 50.0% / 0.0% | 50.0% / 0.0% | **100.0% / 100.0%** |

> [!NOTE]
> Offline/air-gapped run used LatticeDB's built-in deterministic `hash_embed` (128-d). To include native 384-d GGUF `bge-small` neural vector results side-by-side, cache or pull `bge-small` in `~/.cache/latticedb/models` and run `python3 tests/benchmark/graphrag_eval.py --embed-model auto --pull-model --markdown docs/graphrag_benchmark.md`.

## Metric Definitions

- **Gold Evidence Recall (%):** Fraction of ground-truth evidence documents required to answer a query that appear inside the retrieved `(k, max_tokens)` context window, averaged across all 48 queries.
- **All-Hop Complete Answerability (%):** Strict exact-chain metric — `100%` for a query **only** when *every single required hop* (all 2 or 3 gold evidence notes) is simultaneously present in the retrieved budget so an LLM can answer without hallucinating missing links.
- **Latency p50 / p95 (ms):** End-to-end wall-clock query latency measured through the public `liblattice` C ABI (including query embedding, entity resolution, BM25, HNSW, Forward-Push Personalized PageRank, `AS OF` filtering, and prompt formatting).

## Reproducing

Zero extra Python packages are required (runs directly with Python 3 `ctypes` against `zig-out/lib`):

```bash
# 1. Build liblattice in ReleaseFast mode
zig build shared -Doptimize=ReleaseFast

# 2. Run offline deterministic benchmark and regenerate this report
python3 tests/benchmark/graphrag_eval.py --markdown docs/graphrag_benchmark.md

# 3. Run with native GGUF bge-small neural embeddings (uses ~/.cache/latticedb/models or --pull-model)
python3 tests/benchmark/graphrag_eval.py --embed-model bge-small --pull-model
```
