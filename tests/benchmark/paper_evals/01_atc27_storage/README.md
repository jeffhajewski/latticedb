# ACM SIGOPS ATC '27 Storage Evaluation Suite

Reproducibility suite for the storage, zero-copy `16B Span` + `BLOBS`, `fetchPageCold`, user-space copy-on-write `fork()` / `mergeFork()`, key-free encrypted `LENC` / `LSD1` delta sync, and `FaultVfs` power-cut durability claims.

## Quick Start

```bash
# ~2-3 minute end-to-end smoke reproduction of every experiment:
./tests/benchmark/paper_evals/01_atc27_storage/run_all.sh --quick

# Full paper scale (5,000,000 symbols, 100k C11 F_NOCACHE SQLite, 200 Git commits, full LongMemEval):
./tests/benchmark/paper_evals/01_atc27_storage/run_all.sh --full

# Full 97-test FaultVfs power-cut & sector-reordering durability suite (including LENC AEAD sector-tear tests):
zig build crash-test

# Comparative SQLite 3 vs. LatticeDB FaultVfs 4,800-power-cut durability audit (E7):
zig build atc27-fault-vfs-bench

# Pluggable libgit2 custom ODB & code-graph benchmark on Linux 7.5-rc1 (E8, requires libgit2):
zig build atc27-linux-git-bench -- /tmp/linux-kernel-bench 60

# Encrypted backup/sync amplification (gpg+rsync vs FastCDC vs Page-Enc SQLite vs Spans+LENC) & zero-knowledge HTTP relay (E9):
python3 tests/benchmark/paper_evals/01_atc27_storage/encrypted_sync_relay_eval.py

# 64-way live-parent speculative agent rollouts vs APFS clonefile(2) & POSIX fork(2) (E10):
zig build atc27-agent-fork-bench

# Embedded storage engines head-to-head: Kùzu vs DuckDB vs LMDB vs SQLite 3 vs LatticeDB at 64 MiB cache (E11):
PYTHONPATH=bindings/python/src LATTICE_LIB_PATH=zig-out/lib/liblattice.dylib uv run --python 3.13 --with kuzu --with duckdb --with lmdb python tests/benchmark/paper_evals/01_atc27_storage/embedded_engines_kuzu_duckdb_eval.py

# Crash-dirty read-only forensic & container mount recovery: OverlayVfs + EncryptedVfs vs SQLite 3 WAL modes (E12):
zig build atc27-overlay-recovery-bench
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
| **Table 6 (E4 / E10)** (`db.fork()` + `mergeFork()` & 64-way live-parent rollouts vs. `APFS clonefile` & `POSIX fork`) | `zig build span-blob-benchmark -- --clonefile-bench` & `zig build atc27-agent-fork-bench` | `results/e4_clonefile_and_mt_tail.txt`, `results/e10_speculative_agent_forks.txt` |
| **Table 6 (E6)** (Real LongMemEval multi-session agent memory traces) | `python quipu_longmemeval_eval.py --max-sessions 3000` | `results/e6_quipu_longmemeval.txt` |
| **Table 7 (E11)** (Head-to-head vs. Kùzu 0.11.3, DuckDB 2.0.1, LMDB 3.0.0, and SQLite 3 at 64 MiB cache) | `python embedded_engines_kuzu_duckdb_eval.py` | `results/e11_kuzu_duckdb_head_to_head.txt` |
| **Table 8 (E8)** (`libgit2` custom `git_odb_backend` & code graph on Linux 7.5-rc1 kernel) | `zig build atc27-linux-git-bench` (`libgit2_linux_kernel_bench.c`) | `results/e8_libgit2_linux_kernel.txt` |
| **Table 9, Fig. 4–5 (E9)** (`LENC` AEAD + `gpg`/`rsync`/FastCDC/Page-Enc SQLite sync + zero-knowledge HTTP relay + tamper audit) | `python lenc_overhead_and_tamper_eval.py`, `encrypted_delta_eval.py`, & `encrypted_sync_relay_eval.py` | `results/lenc_overhead_and_tamper_eval.txt`, `results/e9_encrypted_sync_relay.txt` |
| **Table 10 (E7 / E12)** (`FaultVfs` 97-test suite, SQLite vs. LatticeDB 4,800-cut matrix, & `OverlayVfs` read-only crashed mount recovery) | `zig build crash-test`, `zig build atc27-fault-vfs-bench`, & `zig build atc27-overlay-recovery-bench` | 97/97 passing tests, `results/e7_sqlite_fault_vfs_audit.txt`, `results/e12_readonly_overlay_recovery.txt` |
