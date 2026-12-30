#!/usr/bin/env bash
# Reproduces Paper 1 (ACM SIGOPS ATC '27) Tables 1-2:
# Variant A (Inline) vs Variant B (Split 1:1) vs Variant C (16B Span + BLOBS)
# across sliced_parent, high_dedup, and heavy_tail distributions, plus
# 16 KiB / 32 KiB / 64 KiB chunk-stride ablation under a strict buffer pool.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
cd "$ROOT_DIR"

SCALE="${SCALE:-50000}"
CACHE_MB="${CACHE_MB:-12}"
QUERIES="${QUERIES:-100}"
FLAG_UPDATES="${FLAG_UPDATES:-5000}"
OUT_DIR="${OUT_DIR:-$ROOT_DIR/tests/benchmark/paper_evals/01_atc27_storage/results}"

mkdir -p "$OUT_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
LOG_FILE="$OUT_DIR/span_blob_ablation_s${SCALE}_c${CACHE_MB}mb_${STAMP}.txt"

echo "[ATC'27] Running Variant A vs B vs C (32 KiB default) + 16/64 KiB chunk sweep..."
echo "         scale=$SCALE cache_mb=$CACHE_MB queries=$QUERIES flag_updates=$FLAG_UPDATES"
echo "         output=$LOG_FILE"

{
  echo "# LatticeDB ATC'27 Span & BLOBS Ablation (scale=$SCALE, cache_mb=$CACHE_MB)"
  echo "# Date (UTC): $STAMP"
  echo ""
  zig build span-benchmark -- \
    --scale "$SCALE" \
    --cache-mb "$CACHE_MB" \
    --queries "$QUERIES" \
    --flag-updates "$FLAG_UPDATES"

  echo ""
  echo "# --- Chunk Stride Sweep: 16 KiB ---"
  zig build span-benchmark -- \
    --only-c \
    --chunk-kb 16 \
    --scale "$SCALE" \
    --cache-mb "$CACHE_MB" \
    --queries "$QUERIES" \
    --flag-updates "$FLAG_UPDATES"

  echo ""
  echo "# --- Chunk Stride Sweep: 64 KiB ---"
  zig build span-benchmark -- \
    --only-c \
    --chunk-kb 64 \
    --scale "$SCALE" \
    --cache-mb "$CACHE_MB" \
    --queries "$QUERIES" \
    --flag-updates "$FLAG_UPDATES"
} | tee "$LOG_FILE"
