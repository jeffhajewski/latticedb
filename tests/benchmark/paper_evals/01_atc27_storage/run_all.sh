#!/usr/bin/env bash
# ==============================================================================
# One-Command Artifact Evaluation Runner — Paper 1 (ACM SIGOPS ATC '27)
#   --quick (default): ~2-3 min smoke reproduction of every paper claim & table
#   --full           : full-scale reproduction (including 5,000,000-symbol E1 &
#                      200-commit real Git history replay E3)
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"
OUT_DIR="${SCRIPT_DIR}/results"
mkdir -p "${OUT_DIR}"

MODE="quick"
for arg in "$@"; do
  case "$arg" in
    --full) MODE="full" ;;
    --quick) MODE="quick" ;;
    *)
      echo "Usage: $0 [--quick | --full]"
      exit 1
      ;;
  esac
done

PY_BIN="${REPO_ROOT}/bindings/python/.venv/bin/python"
if [[ ! -x "${PY_BIN}" ]]; then
  PY_BIN="python3"
fi

echo "================================================================================"
echo " ATC '27 Storage Artifact Evaluation Runner (mode=${MODE})"
echo " Repo root : ${REPO_ROOT}"
echo " Output dir: ${OUT_DIR}"
echo "================================================================================"

cd "${REPO_ROOT}"

echo "[1/8] Building ReleaseFast liblattice shared library..."
zig build shared -Doptimize=ReleaseFast

if [[ "${MODE}" == "full" ]]; then
  echo "[2/8] E1: Scaling 50k -> 5,000,000 symbols (64 MiB F_NOCACHE pool)..."
  zig build span-blob-benchmark -- --scale 50000 --cache-mb 64 | tee "${OUT_DIR}/repro_e1_scale.txt"
  zig build span-blob-benchmark -- --scale 500000 --cache-mb 64 | tee -a "${OUT_DIR}/repro_e1_scale.txt"
  zig build span-blob-benchmark -- --scale 1000000 --cache-mb 64 --build-cache-mb 512 | tee -a "${OUT_DIR}/repro_e1_scale.txt"
  zig build span-blob-benchmark -- --scale 5000000 --skip-a --skip-b --out-degree 2 --cache-mb 64 --build-cache-mb 1024 | tee -a "${OUT_DIR}/repro_e1_scale.txt"
else
  echo "[2/8] E1 (quick): Variant A vs B vs C + chunk sweep + 75%-delete blobsGc (100k symbols)..."
  zig build span-blob-benchmark -- --scale 100000 --cache-mb 64 --chunk-sweep --gc-bench | tee "${OUT_DIR}/repro_e1_quick.txt"
fi

echo "[3/8] E2: Native C11 + Prepared Statements + F_NOCACHE vs SQLite 3..."
if [[ "${MODE}" == "full" ]]; then
  zig build atc27-sqlite-bench -- --nodes 100000 --degree 4 --cache-mb 16 | tee "${OUT_DIR}/repro_e2_sqlite.txt"
  zig build atc27-sqlite-bench -- --nodes 100000 --degree 4 --cache-mb 64 | tee -a "${OUT_DIR}/repro_e2_sqlite.txt"
else
  zig build atc27-sqlite-bench -- --nodes 25000 --degree 4 --cache-mb 16 --queries 100 --updates 1000 | tee "${OUT_DIR}/repro_e2_sqlite_quick.txt"
fi

echo "[4/8] E5: WiscKey / BlobDB 1-Key-1-Blob Value Log vs 16B Span + subspan + Node-Free GC..."
if [[ "${MODE}" == "full" ]]; then
  zig build atc27-vlog-bench | tee "${OUT_DIR}/repro_e5_wisckey_vlog.txt"
else
  zig build atc27-vlog-bench -- --quick | tee "${OUT_DIR}/repro_e5_wisckey_vlog_quick.txt"
fi

echo "[5/8] W1a/W1b/W2 + E3: Real Multi-Language Corpus & Real Git Commit History..."
"${PY_BIN}" "${SCRIPT_DIR}/sqlite_and_corpus_eval.py" | tee "${OUT_DIR}/repro_w1_w2_corpus.txt"
if [[ "${MODE}" == "full" ]]; then
  "${PY_BIN}" "${SCRIPT_DIR}/real_git_history_eval.py" --commits 200 | tee "${OUT_DIR}/repro_e3_git_history.txt"
else
  "${PY_BIN}" "${SCRIPT_DIR}/real_git_history_eval.py" --commits 40 | tee "${OUT_DIR}/repro_e3_git_history_quick.txt"
fi

echo "[6/8] E4 + E6: APFS clonefile(2), 8-Thread Reader p99 Tail, & LongMemEval Agent Memory..."
zig build span-blob-benchmark -- --clonefile-bench --mt-tail | tee "${OUT_DIR}/repro_e4_clonefile_tail.txt"
if [[ "${MODE}" == "full" ]]; then
  "${PY_BIN}" "${SCRIPT_DIR}/quipu_longmemeval_eval.py" --max-sessions 3000 | tee "${OUT_DIR}/repro_e6_longmemeval.txt"
else
  "${PY_BIN}" "${SCRIPT_DIR}/quipu_longmemeval_eval.py" --max-sessions 300 | tee "${OUT_DIR}/repro_e6_longmemeval_quick.txt"
fi

echo "[7/10] Q4 + Q5 + E9: LENC Per-Page AEAD + Key-Free LSD1 Deltas + Blind HTTP Relay + Tamper Audit..."
"${PY_BIN}" "${SCRIPT_DIR}/lenc_overhead_and_tamper_eval.py" | tee "${OUT_DIR}/repro_lenc_security.txt"
"${PY_BIN}" "${SCRIPT_DIR}/encrypted_delta_eval.py" | tee "${OUT_DIR}/repro_encrypted_delta.txt"
"${PY_BIN}" "${SCRIPT_DIR}/encrypted_sync_relay_eval.py" | tee "${OUT_DIR}/repro_e9_encrypted_sync_relay.txt"

echo "[8/10] E10 + E12: 64-Way Live-Parent Speculative Agent Forks & Crash-Dirty Read-Only OverlayVfs Recovery..."
zig build atc27-agent-fork-bench | tee "${OUT_DIR}/repro_e10_agent_forks.txt"
zig build atc27-overlay-recovery-bench | tee "${OUT_DIR}/repro_e12_overlay_recovery.txt"

echo "[9/10] E11 (optional if uv + kuzu/duckdb/lmdb available): Embedded Engines Head-to-Head..."
if command -v uv >/dev/null 2>&1; then
  PYTHONPATH="${REPO_ROOT}/bindings/python/src" LATTICE_LIB_PATH="${REPO_ROOT}/zig-out/lib/liblattice.dylib" \
    uv run --python 3.13 --with kuzu --with duckdb --with lmdb \
    python "${SCRIPT_DIR}/embedded_engines_kuzu_duckdb_eval.py" | tee "${OUT_DIR}/repro_e11_kuzu_duckdb.txt"
else
  echo "  [skip E11] Install uv to run Kuzu + DuckDB + LMDB head-to-head benchmark."
fi

echo "[10/10] E7 (+ optional E8): Comparative SQLite 3 vs LatticeDB FaultVfs Audit & libgit2 Linux ODB..."
if [[ "${MODE}" == "full" ]]; then
  zig build atc27-fault-vfs-bench | tee "${OUT_DIR}/repro_e7_sqlite_fault_vfs.txt"
else
  zig build atc27-fault-vfs-bench -- --txns 20 --mid-trials 100 | tee "${OUT_DIR}/repro_e7_sqlite_fault_vfs_quick.txt"
fi

LINUX_BENCH_REPO="${LINUX_BENCH_REPO:-/tmp/linux-kernel-bench}"
if [[ -d "${LINUX_BENCH_REPO}/.git" ]] && { [[ -f "/opt/homebrew/include/git2.h" ]] || [[ -f "/usr/include/git2.h" ]] || [[ -f "/usr/local/include/git2.h" ]]; }; then
  COMMITS_COUNT=60
  if [[ "${MODE}" != "full" ]]; then
    COMMITS_COUNT=20
  fi
  zig build atc27-linux-git-bench -- "${LINUX_BENCH_REPO}" "${COMMITS_COUNT}" | tee "${OUT_DIR}/repro_e8_libgit2_linux.txt"
else
  echo "  [skip E8] Set LINUX_BENCH_REPO=/path/to/linux and install libgit2 to run atc27-linux-git-bench."
fi

echo "================================================================================"
echo " All ATC '27 Storage evaluations completed successfully! Logs saved in:"
echo "   ${OUT_DIR}"
echo " (Optional) Run full 93-test FaultVfs power-cut suite via: zig build crash-test"
echo "================================================================================"
