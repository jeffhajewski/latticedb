# PVLDB Vol. 20 / VLDB 2027 Hybrid GraphRAG Evaluation Suite

Reproducibility suite for LatticeDB's two-tier `SQ8` + cold-`f32` HNSW index, in-engine GGUF neural embedding & reranking, selectivity-adaptive pre-filtered HNSW & BM25 pushdown, Andersen–Chung–Lang Forward-Push Local Personalized PageRank, incremental multi-level Leiden community hierarchy, temporal `AS OF` supersession, and zero-leakage ACID `forgetClosure` unlearning.

## Quick Start

```bash
# ~90s smoke reproduction:
./tests/benchmark/paper_evals/02_vldb27_hybrid_graphrag/run_all.sh --quick

# Full paper scale:
./tests/benchmark/paper_evals/02_vldb27_hybrid_graphrag/run_all.sh --full
```

## Paper Table & Figure Mapping

| Experiment | Driver Command / Script | Saved Reference Output |
|---|---|---|
| **V1a** (Two-Tier `SQ8` + Cold-`f32` vs. `f32`-Only HNSW at `1k..100k` & `ef_search` sweep) | `zig build vector-benchmark` | `results/v1a_twotier_384d_64mb.txt`, `results/v1a_hnsw_ef_and_scale.txt` |
| **V1b** (In-engine GGUF `bge-small` & `minilm` neural embedding & reranking on Apple AMX/Metal) | `python vldb27_comprehensive_eval.py` | `results/vldb27_comprehensive_eval.txt` |
| **V2** (`50%` $\rightarrow$ `0.05%` multi-tenant selectivity sweep across `40,000` chunks vs. post-filter & SQLite) | `python vldb27_comprehensive_eval.py` | `results/vldb27_comprehensive_eval.txt` |
| **V3** (Forward-Push Local PPR `ε` sweep + hub penalty vs. CSR PageRank vs. 2-Hop BFS up to `400k` edges) | `python vldb27_comprehensive_eval.py` | `results/vldb27_comprehensive_eval.txt` |
| **V4** (Multi-Hop GraphRAG accuracy with neural `bge-small` + Fused vs. Multi-Store DIY latency) | `python tests/benchmark/graphrag_eval.py --embed-model bge-small` & `vldb27_comprehensive_eval.py` | `results/v4_neural_graphrag_eval.txt`, `results/vldb27_comprehensive_eval.txt` |
| **V5** (Changefeed-driven incremental Leiden `:Community` refresh vs. full rebuild) | `python vldb27_comprehensive_eval.py` | `results/vldb27_comprehensive_eval.txt` |
| **V6** (`assertTemporalEdge` `AS OF` accuracy + `forgetClosure` `tombstone` & `hard_delete` zero-leakage audit) | `python vldb27_comprehensive_eval.py` | `results/vldb27_comprehensive_eval.txt` |
| **V7** (Quipu production deployment over 2,678 real `LongMemEval` multi-session dialogues, `84,680` nodes) | `python ../01_atc27_storage/quipu_longmemeval_eval.py` | `../01_atc27_storage/results/e6_quipu_longmemeval.txt` |
