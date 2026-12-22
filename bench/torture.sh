#!/bin/bash
# bench/torture.sh
# Consistency torture test: token-passing / bank-transfer across VMs,
# fork thousands of times at random instants; every Branch must conserve
# the total. Target: 0 violations over 10,000 forks.
# Requires guest VMs (M0/M1 guest spikes unblocked first).
set -euo pipefail

BIN="${EVERETT_BIN:-./everett}"
OUT="${1:-bench/out/torture.txt}"
COUNT="${2:-10000}"
mkdir -p bench/out

echo "=== Consistency torture test ===" | tee "$OUT"
echo "Target: 0 violations over $COUNT forks" | tee -a "$OUT"

if ! "$BIN" up -f examples/shop.world.yaml >/dev/null 2>&1; then
  echo "SKIP: guest VMs not available (everett up failed)" | tee -a "$OUT"
  exit 0
fi

violations=0
for i in $(seq 1 "$COUNT"); do
  total=$("$BIN" run 'shop/*' --matrix - 2>/dev/null || echo "error")
  if [ "$total" != "conserved" ]; then
    violations=$((violations + 1))
    echo "violation at fork $i: $total" | tee -a "$OUT"
  fi
done

echo "violations: $violations / $COUNT" | tee -a "$OUT"
echo "Raw output saved to $OUT"
