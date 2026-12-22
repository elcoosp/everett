# Everett: 60-Day Roadmap

**Day 1 = Tue 22 Dec 2026. Day 60 = Fri 19 Feb 2027.** Capacity: 10 agent-hours per day (600 total).

## Prerequisites (Day 1, 0 €)

- MacBook M4, 32 GB, macOS 15 or later, at least 150 GB of free SSD (check before starting).
- Lima with the `vz` driver and `nestedVirtualization: true`; verify `/dev/kvm` inside the guest.
- Pinned versions: Go, Rust, Linux kernels (ublk, userfaultfd), arm64 Firecracker.
- Public GitHub repository. CI: unit and `-race` on hosted runners; KVM e2e on hosted x86_64 runners if `/dev/kvm` is available there (verify on Day 1), with arm64 e2e and torture runs local. Do not attach a self-hosted runner to a public repo.

```yaml
# lima/host-a.yaml (essentials)
vmType: vz
nestedVirtualization: true
cpus: 8
memory: 20GiB   # 12GiB once host-b exists
disk: 100GiB
```

## Engineering rules

1. Every task has an executable acceptance test written **before** the implementation.
2. At most 4 parallel agents, one package each. Interfaces are frozen at the start of each milestone.
3. One heavy job at a time on the Mac: agents write in parallel, but e2e and torture runs are serialized and scheduled at night.
4. Changes to `internal/cut`, `internal/block` and `internal/pager` need human review, line by line.
5. CI and nightly local runs: unit, `-race`, e2e, torture. A consistency violation stops all feature work.
6. Every performance claim links to a script in `bench/` and its raw output.

## Milestones

| # | Days | Milestone | Exit criterion |
|---|---|---|---|
| M0 | 1-7 | Spikes and spec | Go/no-go passed |
| M1 | 8-14 | One VM, forked | 20 siblings from a live VM |
| M2 | 15-24 | **One host, consistent world** | 1,000 torture forks, 0 violations |
| M3 | 25-34 | Storage and memory at scale | Dedup, incremental cuts, GC |
| M4 | 35-44 | **Multi-host + Raft** | Fork a world spanning 2 hosts |
| M5 | 45-52 | Seal and experiments | k3s demo with matrix and diff |
| M6 | 53-60 | Hardening and release | v0.1 public, reproducible benchmarks |

### M0: Spikes and spec (Days 1-7)

| Day | Work | Acceptance |
|---|---|---|
| 1-2 | Lima VM, repo, CI, Firecracker driver (arm64) | Boot, pause, snapshot, restore from Go on the Mac |
| 3 | uffd pager spike | Guest resumes with lazy memory |
| 4 | ublk and NBD spike | VM boots from a Go-served disk |
| 5 | Restore two clones with identical network config in separate netns | Both reachable, no conflict |
| 6 | Diff snapshot and dirty tracking measurements | Pause time vs RAM size plotted |
| 7 | `spec/cut.tla` | TLC passes with host and coordinator crashes |

**Gate (Day 7).**
- Snapshot or restore unreliable under nested virtualization → change Firecracker and kernel versions; if still broken by Day 10, evaluate Cloud Hypervisor.
- ublk unstable → NBD for v1.
- Diff snapshots unreliable → full snapshots to tmpfs, smaller worlds; evaluate write-protect tracking in a patched Firecracker (Rust) in M3.
- Clones cannot keep connections → stop and solve this first. Nothing else matters without it.

### M1: One VM, forked (Days 8-14)
- `vmm` with jailer; `guestd` (Rust) over vsock: exec, health, reseed, clock.
- Images built from OCI to ext4.
- CoW overlay + manifest v1; File-backend siblings.
- `everett up | exec | checkpoint | fork | rm`.
- **Exit:** a VM running a counter and an open TCP session is forked 20 times; each sibling continues independently.

### M2: Consistent world on one host (Days 15-24)
- `netfabric` v1: per-branch netns, userspace switch, delivery gating.
- Cut state machine matching the TLA+ spec, with abort paths.
- Bank-transfer torture workload over 3 VMs.
- Fault hooks: delay, loss, partition.
- **Exit:** 1,000 forks at random instants, total conserved in all of them; kill -9 of the agent at each phase leaves no partial Cut.
- **This is the first releasable artifact.** Record the demo now.

### M3: Storage and memory (Days 25-34)
- Content-addressed chunk store, zstd, zero elision, background flush after resume, disk quota.
- Index flattening for deep snapshot chains.
- uffd pager with recorded prefetch order.
- Mark-and-sweep GC with grace period.
- **Exit:** 100-deep chain keeps read latency within 2x of depth 1; GC under concurrent forks never removes a live chunk.

### M4: Multi-host and control plane (Days 35-44)
| Days | Work |
|---|---|
| 35-37 | Raft FSM, gRPC sessions, leases and fencing |
| 38-39 | Second Linux VM, Lima `user-v2` network, tunnel, distributed cut |
| 40-41 | Peer chunk transfer, locality scheduler |
| 42-44 | Chaos: kill leader, kill host, partition control plane |

**Exit:** 5-VM world across 2 Linux VMs, forked under load; leader killed mid-cut results in a clean abort.
**Gate (Day 40):** distributed cut unstable → ship single-host worlds with multi-host placement of whole branches.

### M5: World seal and experiments (Days 45-52)
- `sealgw`: deny, stub, allow; DNS; attempt log. `replay` for plain HTTP.
- Experiment YAML, oracles, matrix runner, `diff`, `bisect`.
- Web UI: cut DAG and branch status (server-rendered).
- **Exit:** the headline demo, scripted end to end.

### M6: Release (Days 53-60)
| Days | Work |
|---|---|
| 53-54 | Benchmark suite against full-copy and cold-boot baselines |
| 55-56 | Security pass, fuzzing, 10,000-fork soak |
| 57-58 | Docs, quickstart on one host, architecture article |
| 59 | Three-minute demo video, v0.1 tag |
| 60 | Publish (repo, article, Show HN) |

## The headline demo

A live world: k3s (3 VMs), Postgres, NATS, under checkout traffic.

1. Checkpoint it, without restarting anything.
2. Fork 10 branches (more if measurements allow; idle branches can be suspended).
3. Run two migration strategies against several faults.
4. Show which branches lose orders, and diff one against a healthy sibling.
5. Show that every attempt to call the payment API was blocked and logged.

## Cut order if late

Drop, in this order: web UI → eBPF fast path → `bisect` → `replay` mode → uffd peer transfer → multi-host cut.

**Never drop:** consistent cut, torture test, sealed network, benchmarks.

## Weekly checkpoint

Each Friday: demo what runs, update the target table with measured values, write one ADR, delete dead code, and re-plan the next milestone only.
