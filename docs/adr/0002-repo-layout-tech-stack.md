# ADR-0002: Repository layout, tech stack and CI

## Status
Accepted (M0)

## Context
Everett is a Go control plane with a Rust guest agent, targeting arm64 nested virtualization on a single MacBook (M4, 32 GB) via Lima (vz driver, nestedVirtualization). The roadmap mandates executable acceptance tests before implementation, at most 4 parallel agents (one package each), serialized e2e/torture runs, line-by-line human review of internal/cut, internal/block and internal/pager, and benchmarks linked to scripts in bench/.

## Decision
Repository layout (docs/architecture.md §12):

- cmd/{everett,everettd,everett-hos
- internal/control/{raft,fsm,scheduler,gc}
- internal/cut/ (coordinator + participant state machines)
- internal/vmm/ (Firecracker driver, jailer)
- internal/pager/ (uffd, prefetch)
- internal/block/ (ublk, overlay, manifests)
- internal/chunk/ (CAS, cache, S3, peer transfer)
- internal/netfabric/ (switch, tunnel, faults)
- internal/seal/ (world seal)
- internal/experiment/ (matrix, oracles, diff, bisect)
- guest/guestd/ (Rust, vsock)
- spec/cut.tla, bench/, test/e2e/, docs/adr/

Tech stack:
- Control plane, host agent, CLI: Go (go1.27.5)
- Guest agent: Rust (vsock, exec, health, reseed, clock)
- VMM: arm64 Firecracker (HTTP API over Unix socket)
- Consensus: etcd-io/raft + embedded Pebble KV, 3 replicas
- Chunks: content-addressed, zstd, zero elision, dedup; S3-shaped local directory store
- Memory: userfaultfd pager + MAP_PRIVATE file backend
- Block: ublk (NBD fallback for dev)
- Network: per-branch netns, userspace switch over TAP, host-to-host UDP tunnel
- CI: GitHub Actions (go vet, go test, go test -race); KVM e2e only when /dev/kvm available on hosted runners; arm64 e2e + torture local only. No self-hosted runner on public repo.

## Consequences
- `gofmt`, `go vet`, `go test -race` are required on every change (enforced by CI).
- internal/cut, internal/block, internal/pager changes need line-by-line human review.
- No guest agent code is written until the uffd pager spike (M0 Day 3) confirms feasibility.
- If diff snapshots are unreliable under nested virtualization, fall back to full snapshots to tmpfs (roadmap gate).

## Related
docs/architecture.md, docs/roadmap.md, spec/cut.tla, .github/workflows/ci.yml
