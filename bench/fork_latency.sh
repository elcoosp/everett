#!/bin/bash
# bench/fork_latency.sh
# Measures fork resume latency for 1 VM of 1 GiB.
# Target: < 500 ms to resume (same host, warm).
set -euo pipefail

BIN="${EVERETT_BIN:-./everett}"
OUT="${1:-bench/out/fork_latency.txt}"
mkdir -p bench/out

echo "=== Fork latency benchmark (1 VM, 1 GiB) ===" | tee "$OUT"
echo "Target: < 500 ms to resume (same host, warm)" | tee -a "$OUT"

# Baseline: fork a single VM from a warm cut and measure resume time.
for i in $(seq 1 5); do
  start=$(date +%s%N)
  "$BIN" fork shop@warm -n 1 >/dev/null 2>&1 || true
  end=$(date +%s%N)
  latency_ms=$(( (end - start) / 1000000 ))
  echo "fork $i: ${latency_ms} ms" | tee -a "$OUT"
done

echo "" | tee -a "$OUT"
echo "Raw output saved to $OUT"
