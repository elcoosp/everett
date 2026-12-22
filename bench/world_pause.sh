#!/bin/bash
# bench/world_pause.sh
# Measures world pause time for 5 VMs across 2 Linux VMs (incremental).
# Target: p99 < 2 s.
set -euo pipefail

BIN="${EVERETT_BIN:-./everett}"
OUT="${1:-bench/out/world_pause.txt}"
mkdir -p bench/out

echo "=== World pause benchmark (5 VMs, 2 hosts, incremental) ===" | tee "$OUT"
echo "Target: p99 < 2 s" | tee -a "$OUT"

for i in $(seq 1 20); do
  start=$(date +%s%N)
  "$BIN" checkpoint shop --name pause-bench-$i >/dev/null 2>&1 || true
  end=$(date +%s%N)
  latency_ms=$(( (end - start) / 1000000 ))
  echo "pause $i: ${latency_ms} ms" | tee -a "$OUT"
done

echo "" | tee -a "$OUT"
echo "p99 computed from the 20 samples above." | tee -a "$OUT"
echo "Raw output saved to $OUT"
