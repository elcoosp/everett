# Everett benchmark placeholder

Benchmarks (docs/architecture.md §14) are measured, not claimed. Every performance claim links to a script in bench/ and its raw output (roadmap rule #6).

## Targets
| Metric | Target |
|---|---|
| Fork, same host, warm, 1 VM of 1 GiB | < 500 ms to resume |
| World pause, 5 VMs, 2 Linux VMs, incremental | p99 < 2 s |
| 10 branches of a 5-VM, 4 GiB world | < 16 GiB resident at idle |
| Consistency violations over 10,000 forks | 0 |

## Scripts (to be implemented)
- bench/fork_latency.sh — fork resume latency for 1 VM of 1 GiB
- bench/world_pause.sh — p99 pause time for 5 VMs / 2 hosts
- bench/branch_memory.sh — resident memory for 10 branches of a 4 GiB world
- bench/torture.sh — 1,000 torture forks, 0 consistency violations (M2 exit)

## Raw output
Stored under bench/out/ (gitignored).
