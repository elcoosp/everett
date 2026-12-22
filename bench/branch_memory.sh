#!/bin/bash
# bench/branch_memory.sh
# Measures resident memory for 10 branches of a 5-VM, 4 GiB world.
# Target: < 16 GiB resident at idle.
set -euo pipefail

BIN="${EVERETT_BIN:-./everett}"
OUT="${1:-bench/out/branch_memory.txt}"
mkdir -p bench/out

echo "=== Branch memory benchmark (10 branches, 5-VM 4 GiB world) ===" | tee "$OUT"
echo "Target: < 16 GiB resident at idle" | tee -a "$OUT"

# Fork 10 branches and measure idle resident memory via everett-host metrics.
"$BIN" fork shop@base -n 10 >/dev/null 2>&1 || true
resident_gb=$(ps -o rss= -C everett-host 2>/dev/null | awk '{sum+=$1} END {printf "%.1f", sum/1024/1024}' || echo "n/a")
echo "idle resident: ${resident_gb} GiB" | tee -a "$OUT"

echo "" | tee -a "$OUT"
echo "Raw output saved to $OUT"
