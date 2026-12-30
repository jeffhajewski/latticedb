# LatticeDB Research Paper Reproducibility & Evaluation Suite

This directory houses the self-contained, reproducible benchmark, ablation, and fault-injection runners backing the three LatticeDB research papers (ordered by 2027 submission calendar):

| Directory | Target Venue & Deadline | Technical Scope |
| :--- | :--- | :--- |
| `01_atc27_storage/` | **ACM SIGOPS ATC 2027** (`Jan 19, 2027`) *(or USENIX FAST '28 Spring)* | `LTX4` single-file storage, `16 B Span` + content-addressed LZ4 `BLOBS` (Variants A/B/C & chunk sweeps), cold-read buffer-pool isolation (`fetchPageCold`), `OverlayVfs` `O(1)` CoW `fork`/`mergeFork`, `LENC` page-AEAD + key-free `LSD1` ciphertext deltas, and `FaultVfs` power-cut/reordered-write proofs |
| `02_vldb27_hybrid_graphrag/` | **PVLDB Volume 20 / VLDB 2027** (`Mar 1, 2027`, abstract `Feb 25, 2027`) | Two-tier `SQ8` + cold-`f32` HNSW, in-engine GGUF bi-encoder/cross-encoder, selectivity-adaptive pre-filtered HNSW & BM25 pushdown, fused single-snapshot GraphRAG (`Forward-Push Local PPR` + incremental `Hierarchical Leiden` + `AS OF`), and zero-leakage ACID provenance erasure (`forgetClosure`) |
| `03_cidr28_agentic_arch/` | **CIDR 2028** (`Early Aug 2027`) | Unified single-file MVCC engine vs. 4-store local AI "glue stacks" under strict RAM caps, cross-index crash skew, multi-agent speculative CoW memory workflows (Quipu), and `LPR1` packed wire protocol across native & `wasm32-wasi` |

## Real-World Evaluation Workloads

1. **W1 — 5M+ Symbol Multi-Language Code Corpus**: Linux Kernel / CPython / TypeScript / Zig repository graph (`:Document`, `:Section`, `:Symbol`, `:SymbolVersion` with zero-copy `subspan` bodies and commit history).
2. **W2 — Quipu Multi-Agent Trace & Long-Term Memory**: Agent `:Run` / `:Step` / `:ToolCall` / `:Entity` trajectories with repeated 16–64 KB system prompts, `List<Span>` streamed tool outputs, temporal `AS OF` facts, and speculative CoW sandboxes.
3. **W3 — Zero-Knowledge Encrypted Vault Sync**: `100k`-note `LENC` XChaCha20-Poly1305 vault replicated across untrusted object storage via `LSM1` manifests and `LSD1` key-free ciphertext page deltas.
4. **W4 — Multi-Tenant Regulated RAG & GDPR Unlearning**: `1M` chunks across `1,000` Zipfian tenants (`0.01%`–`20%` selectivity) with transitive `forgetClosure` zero-leakage audits.
5. **W5 — Edge / Browser Offline Knowledge Engine**: `wasm32-wasi` + SIMD128 execution under `<64 MB` heap budgets via `LPR1`.

## Quick Start (Existing Reproducible Runners)

```bash
# Paper 1 (ATC '27): Variant A (Inline) vs B (Split) vs C (Span+BLOBS) + 4..128 KiB chunk sweep
bash tests/benchmark/paper_evals/01_atc27_storage/run_span_blob_ablations.sh

# Paper 1 (ATC '27): T7 cold-read BufferPool isolation & T8 small-blob packing GC aging
zig build span-benchmark -- --scale 50000 --cache-mb 16 --storage-ablations

# Paper 1 (ATC '27): Head-to-head vs SQLite 3 (Inline WAL & Split Zlib) + Git packfile + CoW fork()
bindings/python/.venv/bin/python tests/benchmark/paper_evals/01_atc27_storage/sqlite_and_corpus_eval.py

# Paper 1 (ATC '27): LENC page-AEAD overhead, 500-trial tamper audit, and key-free LSD1 deltas
bindings/python/.venv/bin/python tests/benchmark/paper_evals/01_atc27_storage/lenc_overhead_and_tamper_eval.py --nodes 4000
bindings/python/.venv/bin/python tests/benchmark/paper_evals/01_atc27_storage/encrypted_delta_eval.py --notes 10000

# Paper 1 (ATC '27): Deterministic FaultVfs power-cut & write-reordering verification suite
zig build crash-test

# Paper 2 (VLDB '27): Multi-hop & temporal GraphRAG vs BM25 / Vector / Flat Hybrid RRF
zig build shared -Doptimize=ReleaseFast
python3 tests/benchmark/graphrag_eval.py
```
