#!/bin/bash
# bench/README usage helper: run all benchmarks and collect raw output.
set -euo pipefail

cd "$(dirname "$0")"
mkdir -p out

echo "Running Everett benchmark suite..."
./fork_latency.sh out/fork_latency.txt
./world_pause.sh out/world_pause.txt
./branch_memory.sh out/branch_memory.txt
./torture.sh out/torture.txt 10000 || true

echo "All benchmarks complete. Raw output in bench/out/"
