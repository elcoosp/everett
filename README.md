<div align="center">
  <img src="https://cdn.jsdelivr.net/gh/elcoosp/everett@main/docs/logo.jpg" alt="Everett logo" width="300"/>
  <p>
    <strong>Clone a running distributed-system world into isolated universes and try the next migration, fault, or upgrade on each fork.</strong><br/>
    Everett takes a live cluster &mdash; its VMs, memory, disks, and open TCP connections &mdash; captures a causally consistent cut, and instantiates N independent branches from it. Branches keep the parent's IPs and MACs but are sealed off on the host, with egress denied by default, so you can run a risky upgrade or inject faults without touching production. The cut protocol is specified in TLA+ and validated with TLC, and the fork path is covered by conservation and crash-injection torture tests.
  </p>
  <p>
    <a href="https://github.com/elcoosp/everett/actions"><img src="https://img.shields.io/github/actions/workflow/status/elcoosp/everett/ci.yml?style=flat-square&label=build" alt="Build status"/></a>
    <a href="https://go.dev/"><img src="https://img.shields.io/badge/Go-1.27.5-00ADD8?style=flat-square" alt="Go version"/></a>
    <a href="docs/roadmap.md"><img src="https://img.shields.io/badge/status-experimental-lightgrey?style=flat-square" alt="Status"/></a>
  </p>
  <p>
    <a href="#quickstart">Quickstart</a> &bull;
    <a href="#features">Features</a> &bull;
    <a href="#how-it-works">How it works</a> &bull;
    <a href="#usage">Usage</a> &bull;
    <a href="#status">Status</a> &bull;
    <a href="docs/architecture.md">Architecture</a>
  </p>
</div>

## Why this exists

Testing a migration, schema change, or failover on a live cluster is risky, and you usually cannot take a real checkpoint of a distributed system at an instant you can replay. Everett treats the **world** (the set of VMs, networks, disks, and egress policy) as the unit: it captures a consistent cut of a running world and clones it into N isolated universes, so each branch can run a different strategy under fault. Prior single-VM forking tools exist (forkd, Mitos, sproutfs, AgentENV); Everett's bet is the world-level cut, sealed network, and experiment engine in one system, with the trade-off that it targets arm64 nested virtualization on a single machine today.

## Quickstart

Prerequisites: Go 1.27.5 to build and test. To fork a base image you need a disk image and a store/output directory; to launch siblings in real Firecracker VMs (`--run`) you additionally need a kernel and working nested virtualization (live-VM e2e is currently blocked by a known Lima guest-SSH issue, see `docs/BUG-0001-lima-guest-ssh.md`).

Build and test:

```bash
go build ./...
go vet ./...
go test -race ./...
```

Create a world from the included example (5 VMs: k3s, Postgres, NATS, app, load balancer):

```bash
go build -o everett ./cmd/everett
./everett up -f examples/shop.world.yaml
```

```text
everett up: world "shop" created with 5 VM(s), 1 net(s), 1 disk(s), egress=deny
```

Fork 3 independent siblings from a base image (file backend; each gets its own disk and a content-addressed manifest):

```bash
head -c 3000000 /dev/urandom > base.img   # stand-in for a real disk image
./everett fork --image base.img --store store --out out -n 3
```

```text
forked 3 siblings from base.img (3000000 bytes, base b7e73e9022268d70fffeb5d5115a9516bad94f576c9f80614aa6b76514f5f7d2):
  cut-000 disk=out/cut-000/disk.img manifest=out/cut-000/manifest.json
  cut-001 disk=out/cut-001/disk.img manifest=out/cut-001/manifest.json
  cut-002 disk=out/cut-002/disk.img manifest=out/cut-002/manifest.json
```

Add `--run --kernel vmlinuz --cmd "<cmd>"` to launch each sibling in a VM and run a command there.

## Features

- **Consistent cuts of whole worlds** — pause every VM, capture vmstate + memory + disk manifests, and commit atomically through the control plane; a cut exists entirely or not at all. The protocol is specified in TLA+ (`spec/cut.tla`) and TLC-validated, and SIGKILLing the host agent at any cut phase leaves no partial cut and no resurrection (`internal/cutcrash`).
- **Isolated, independent branches** — branches keep the parent's guest IPs and MACs but are isolated per-branch on the host; a bank-transfer workload across a 3-VM world is conserved and siblings stay independent across forks (`internal/workload`).
- **Sealed network by default** — egress is denied (RST/NXDOMAIN, every attempt logged) with optional stub/replay/allow modes, so a fork cannot charge a real card or email a real person (`internal/seal`).
- **Cheap forks from any image** — content-addressed chunked manifests with file-backend siblings; `fork --image` produces N disks and manifests today, with dedup/incremental cuts and GC on the roadmap (`internal/fork`, `internal/chunk`).
- **Fault-injected networking with exact accounting** — a userspace switch with delay/loss/partition/bandwidth/gate hooks; delivery conservation (sent = delivered + dropped + gated) holds across 1,000 iterations in five fault modes (`internal/netfabric`).
- **Experiment-ready** — matrix/oracle/diff/bisect design and a bank-transfer workload that proves conservation; the CLI matrix runner is in progress (M5) (`internal/experiment`, `internal/workload`).
- **Crash-safe, fenced control plane** — idempotent, epoch-fenced commands with abort-on-timeout; killing the coordinator or a host mid-cut aborts cleanly instead of leaving a partial fork (`internal/cut`).

## How it works

A cut is a coordinator-driven, epoch-based state machine: `IDLE → PREPARE → PAUSE → CAPTURE → COMMIT → RESUME`, with `ABORT → RESUME` on any failure or timeout. `PREPARE` flushes dirty chunks and checks space on every host; `PAUSE` stops frame delivery and pauses vCPUs; `CAPTURE` happens only after every VM is paused; `COMMIT` writes manifests through Raft so the cut is atomic; `RESUME` brings everything back. Pausing all VMs before capturing any (and resuming none until all are captured) is what makes it consistent: a frame received in a captured state was sent before its sender paused, and frames sent-but-undelivered are simply lost in a branch, which Ethernet permits and TCP repairs.

```mermaid
flowchart TD
    IDLE -->|submit cut| PREPARE
    PREPARE -->|all hosts ack| PAUSE
    PAUSE -->|all hosts ack| CAPTURE
    CAPTURE -->|manifests durably logged| COMMIT
    COMMIT --> RESUME
    PREPARE -->|failure or timeout| ABORT
    PAUSE -->|failure or timeout| ABORT
    CAPTURE -->|failure or timeout| ABORT
    ABORT -->|resume all VMs| RESUME
    RESUME --> DONE([done])
```

The system is a Go control plane (etcd raft + embedded KV, gRPC) with a host agent per KVM host, a Rust guest agent (`guest/guestd`, reached over vsock or a Unix socket) for exec/health/reseed/clock, a Firecracker VMM driver, a copy-on-write block server, a userfaultfd pager, and the userspace network switch. Storage is content-addressed and chunked; memory uses a file backend (`MAP_PRIVATE`) or a uffd pager for remote restores.

See [`docs/architecture.md`](docs/architecture.md) for the full design, scope, and durability contract, and [`docs/adr/`](docs/adr/) for the key decisions.

## Usage

```
everett <command> [args]
commands: up, checkpoint, fork, run, diff, rm
```

| Command | What it does | Status |
| --- | --- | --- |
| `everett up -f world.yaml` | Parse and validate a world, report its VMs/networks/disks | works |
| `everett fork --image disk.img --store dir --out dir -n N` | Fork N siblings (disk + manifest) from a base image | works |
| `everett fork --image disk.img --store dir --out dir -n N --run --kernel k --cmd "cmd"` | Launch siblings in Firecracker and run a command | launcher in place; live e2e pending |
| `everett checkpoint <world> --name <n>` | Submit a checkpoint cut | submit-only (M1) |
| `everett fork <world@cut> -n N` | Fork a world at a cut | submit-only (M1) |
| `everett run ...` / `everett diff ...` / `everett rm ...` | Experiment matrix runner / diff / remove | stubs (M5/M1) |

Worlds are YAML (`apiVersion: everett/v1`, `kind: World`) describing VMs, networks, disks, and egress; see [`examples/shop.world.yaml`](examples/shop.world.yaml). The fork-from-image path is covered by tests including a real `guestd` wire round-trip and sibling-independence checks (`internal/fork`).

## Status

> [!NOTE]
> Everett is **experimental / pre-v1**. The consistent-cut protocol, fork storage/manifests, network fault injection, and the workload/crash torture suites are implemented and passing under `go test -race ./...`. Live-VM end-to-end (Firecracker + `guestd` over vsock/UDS) is blocked by a known Lima guest-SSH issue (`docs/BUG-0001-lima-guest-ssh.md`), vsock is compile-verified but not runtime-tested, and several CLI commands (`run`, `diff`, `rm`) and the `world@cut` fork path are stubs or submit-only (M1/M5). Performance targets in `docs/architecture.md` are not yet measured; `bench/` scripts are in place for when they are.

- **Platforms:** arm64 (macOS host via Lima `vz` with nested virtualization, or Linux KVM). Control plane, host agent, and CLI are Go 1.27.5; the guest agent is Rust.
- **Known limits:** no multi-host cuts or Raft control plane yet (M4); no dedup/incremental storage or GC yet (M3); live e2e pending.
- **Support:** open an issue at https://github.com/elcoosp/everett/issues.

## Learn more

- [Architecture](docs/architecture.md) — model, cut protocol, storage, network, seal, control plane
- [Roadmap](docs/roadmap.md) — M0–M6 with exit criteria and the headline demo
- [Decision records](docs/adr/) — consistent cut protocol; repo layout and tech stack
- [Example world](examples/shop.world.yaml) — a 5-VM shop cluster
- [Benchmark scripts](bench/) — fork latency, pause, branch memory, torture
- [Cut specification](spec/cut.tla) — TLA+ model validated with TLC

## License

Apache-2.0 © 2026 elcoosp. See [LICENSE](LICENSE).
