# ACM SIGOPS ATC '27 Storage Evaluation Suite

Reproducibility suite for the storage, zero-copy `16B Span` + `BLOBS`, `fetchPageCold`, user-space copy-on-write `fork()` / `mergeFork()`, key-free encrypted `LENC` / `LSD1` delta sync, and `FaultVfs` power-cut durability claims.

## Quick Start

```bash
# ~2-3 minute end-to-end smoke reproduction of every experiment:
./tests/benchmark/paper_evals/01_atc27_storage/run_all.sh --quick

# Full paper scale (5,000,000 symbols, 100k C11 F_NOCACHE SQLite, 200 Git commits, full LongMemEval):
./tests/benchmark/paper_evals/01_atc27_storage/run_all.sh --full

# Full 92-test FaultVfs power-cut & sector-reordering durability suite:
zig build crash-test
```

## Paper Table & Figure Mapping

| Paper Section / Table / Figure | Driver Command / Script | Saved Reference Output |
|---|---|---|
| **Table 3, Fig. 2a** (`50k` $\rightarrow$ `5M` symbols, Variant A/B/C, 8-thread `p99` tail) | `zig build span-blob-benchmark` | `results/e1_million_scale.txt`, `results/e4_clonefile_and_mt_tail.txt` |
| **Table 4, Fig. 3** (`4 KiB..128 KiB` LZ4 chunk sweep) | `zig build span-blob-benchmark -- --chunk-sweep` | `results/chunk_4k_128k_sweep.txt` |
| **Table 5, Fig. 2b** (`75%`-delete online `blobsGc`, zero node rewrites) | `zig build span-blob-benchmark -- --gc-bench` | `results/e5_wisckey_vlog_vs_span.txt` |
| **Table 6 (E2)** (Compiled C11 + `F_NOCACHE` vs. SQLite 3 Inline & Hand-Normalized) | `zig build atc27-sqlite-bench` (`native_sqlite_nocache_bench.c`) | `results/e2_native_sqlite_nocache.txt` |
| **Table 6 (E5)** (WiscKey / `BlobDB` 1-key-1-blob `.vlog` vs. `16B Span` + `subspan` + GC) | `zig build atc27-vlog-bench` (`wisckey_vlog_vs_span_bench.c`) | `results/e5_wisckey_vlog_vs_span.txt` |
| **Table 6 (W1a/W1b/W2)** (99 6-language source files + multi-commit + CoW branches) | `python sqlite_and_corpus_eval.py` | `results/sqlite_and_corpus_eval.txt` |
| **Table 6 (E3)** (200 real Git commits + moved-span FTS invariance + `LSD1` deltas) | `python real_git_history_eval.py --commits 200` | `results/e3_real_git_history.txt` |
| **Table 6 (E4)** (`db.fork()` + `mergeFork()` vs. macOS `APFS clonefile(2)`) | `zig build span-blob-benchmark -- --clonefile-bench` | `results/e4_clonefile_and_mt_tail.txt` |
| **Table 6 (E6)** (Real LongMemEval multi-session agent memory traces) | `python quipu_longmemeval_eval.py --max-sessions 3000` | `results/e6_quipu_longmemeval.txt` |
| **Table 7, Fig. 4–5** (`LENC` per-page AEAD cost + key-free `LSD1` sync + 500-trial tamper audit) | `python lenc_overhead_and_tamper_eval.py` & `encrypted_delta_eval.py` | `results/lenc_overhead_and_tamper_eval.txt`, `results/encrypted_delta_10k_eval.txt` |
| **Table 8** (`FaultVfs` power-cut & torn/reordered sector suites) | `zig build crash-test` | 92/92 passing tests |
