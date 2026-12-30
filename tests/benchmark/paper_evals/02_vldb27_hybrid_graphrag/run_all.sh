#!/usr/bin/env bash
# ==============================================================================
# One-Command Reproducibility Runner — Paper 2 (PVLDB Vol. 20 / VLDB 2027)
#   --quick (default): ~90s end-to-end reproduction of V1..V6
#   --full           : full-scale 100k 384-d HNSW + 40k selectivity + 400k-edge PPR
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

cd "${REPO_ROOT}"
echo "[1/4] Building ReleaseFast liblattice..."
zig build shared -Doptimize=ReleaseFast

echo "[2/4] V1a: Two-Tier SQ8 + Cold-f32 HNSW Scale & ef_search Sensitivity..."
if [[ "${MODE}" == "full" ]]; then
  zig build vector-benchmark -- --dims 128 --quick 2>&1 | tee "${OUT_DIR}/repro_v1a_128d.txt"
  zig build vector-benchmark -- --dims 384 --scale 100000 --ef-c 100 --pool-mb 64 --scale-only 2>&1 | tee "${OUT_DIR}/repro_v1a_384d_64mb.txt"
  zig build vector-benchmark -- --dims 384 --scale 100000 --ef-c 100 --pool-mb 64 --f32-only --scale-only 2>&1 | tee -a "${OUT_DIR}/repro_v1a_384d_64mb.txt"
else
  zig build vector-benchmark -- --dims 128 --scale 10000 --ef-c-sweep-only 2>&1 | tee "${OUT_DIR}/repro_v1a_quick.txt"
fi

echo "[3/4] V4a: Multi-Hop GraphRAG vs Flat RAG (BM25, Vector, Hybrid RRF, GraphRAG)..."
"${PY_BIN}" "${REPO_ROOT}/tests/benchmark/graphrag_eval.py" --embed-model auto | tee "${OUT_DIR}/repro_v4a_multihop.txt"

echo "[4/4] V1b + V2 + V3 + V4b + V5 + V6: GGUF, Selectivity Sweep, Local PPR, DIY vs Fused, Incremental Leiden, forgetClosure..."
if [[ "${MODE}" == "full" ]]; then
  "${PY_BIN}" "${SCRIPT_DIR}/vldb27_comprehensive_eval.py" | tee "${OUT_DIR}/repro_vldb27_comprehensive.txt"
else
  "${PY_BIN}" "${SCRIPT_DIR}/vldb27_comprehensive_eval.py" --quick | tee "${OUT_DIR}/repro_vldb27_comprehensive_quick.txt"
fi

echo "All VLDB '27 Hybrid GraphRAG evaluations completed! Logs saved in: ${OUT_DIR}"
