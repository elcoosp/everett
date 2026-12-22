# Everett: Architecture

> `fork()` for entire distributed systems.

Take a running cluster (VMs, memory, disks, open TCP connections, in-flight work), and clone it into N isolated, live universes. Run a different upgrade, fault, migration or agent in each. Diff the outcomes. Keep the one that worked.

"Everett" is a working name (many-worlds interpretation). Check availability before publishing.

```console
$ everett up -f shop.world.yaml                 # 5 VMs: k3s, Postgres, NATS, app
$ everett checkpoint shop --name pre-migration
$ everett fork shop@pre-migration -n 10
$ everett run 'shop/*' --matrix experiments.yaml
$ everett diff shop/17 shop/31
```

## 1. Scope

**Goals**
- G1. Causally consistent checkpoint of a multi-VM, multi-host world, with no guest application changes.
- G2. Fork cost proportional to what diverges, not to world size.
- G3. Forks cannot affect each other or the outside world by default.
- G4. A control plane that survives the loss of any single node.
- G5. Experiments as a first-class API: matrix, oracles, diff, bisect.

**Non-goals (v1):** deterministic replay, GPUs, non-Linux guests, heterogeneous CPU fleets, writing a VMM, hostile multi-tenancy.

**Prior art.** Single-microVM forking already exists in several open-source projects (forkd, Mitos, sproutfs, AgentENV). Consistent snapshots of networked VMs were studied in research (VIOLIN). Everett's bet is the **world** as the unit: consistent cut, sealed network, distributed CoW storage and experiment engine in one system.

**Reference platform: one MacBook (M4, 32 GB), 0 € of infrastructure.**

```
macOS (M3 or later, macOS 15+)
 └── Lima, vz driver, nestedVirtualization: true
      ├── linux "host-a"  12 GB  /dev/kvm  everett-host + Firecracker microVMs
      └── linux "host-b"  10 GB  /dev/kvm  everett-host + Firecracker microVMs
          (from milestone M4; until then host-a alone gets 20 GB)
```

Everything is arm64. The three control-plane replicas are processes spread over the two Linux VMs, and the chunk store is a local directory behind an S3-shaped interface. Fault tolerance is demonstrated by killing processes and VMs: it says nothing about real hardware failures, since both "hosts" share one machine. All benchmarks are labelled "nested virtualization on M4".

## 2. Model

| Object | Definition |
|---|---|
| World | Set of VMs + private L2 networks + disks + egress policy |
| Cut | Immutable, consistent checkpoint of a whole World |
| Branch | A World instantiated from a Cut; has a parent Cut |
| Experiment | Branches × actions × oracles |

Cuts and Branches form a DAG, like commits.

```
Cut      { id, world_id, parent, vms[], net_state, created_at, format }
VMState  { vmstate_blob, mem_manifest, disk_manifests[], config }
Manifest { logical_size, chunk_size, chunks[]: BLAKE3 | ZERO }
```

`Cut.id` is the hash of its canonical encoding.

## 3. System overview

```
 everett CLI / Web UI / SDK
           │ gRPC + REST
   ┌───────▼─────────────────────────┐
   │ control plane (3 nodes, Raft)   │  worlds, cuts, leases, placement, GC
   └───────┬─────────────────────────┘
           │ gRPC streams (mTLS)
   ┌───────▼───────────── host agent (one per KVM host) ────────────────┐
   │ vmm driver   pager        blockd        netfabric       sealgw     │
   │ Firecracker  File / uffd  CoW on ublk   TAP + switch    egress     │
   │                      chunk cache (NVMe)                            │
   └───────┬────────────────────────────────────────────────────────────┘
           ▼
     chunk store (local directory, S3-shaped API) + host-to-host transfer

 guest: everett-guestd (Rust), reached over vsock
```

## 4. The consistent cut

This is the core of the project.

**Invariant.** In a Cut, no VM records the receipt of a frame that its sender does not record as sent (no orphan messages).

**Protocol** (coordinator = the control-plane leader):

```
IDLE → PREPARE → PAUSE → CAPTURE → COMMIT → RESUME
                   └────────┴──── any failure/timeout ──→ ABORT → RESUME
```

1. `PREPARE(cut, epoch)`: each host pre-flushes dirty disk chunks and checks free space.
2. `PAUSE`: netfabric stops delivering to a VM's TAP, then pauses its vCPUs. All hosts ack.
3. `CAPTURE`: only after **every** VM of the world is paused: vmstate, memory diff, disk manifest (after draining in-flight I/O).
4. `COMMIT`: manifests are written through Raft. The Cut exists entirely or not at all.
5. `RESUME`.

**Why it is consistent.** No VM resumes before all VMs are captured. A frame received in a captured state was therefore sent before its sender paused. Frames sent but not yet delivered are not part of the Cut: in a Branch they are simply lost, which Ethernet permits and TCP repairs by retransmission.

**Failure rules.** Each PAUSE carries a deadline. A host that loses the coordinator aborts and resumes its VMs. A commit requires capture acks from all hosts under the same epoch, so a stale host cannot complete an old cut. Specify this in TLA+ before writing the Go.

**Pause budget.** Full memory dumps are too slow for large worlds. Use dirty-page tracking and Firecracker diff snapshots written to tmpfs, then chunk and upload after RESUME. Verify the maturity of diff snapshots in the pinned Firecracker release during week 1.

## 5. Memory

Two restore paths, chosen by the scheduler:

| Path | When | Behaviour |
|---|---|---|
| File backend | Siblings on a host holding the image | `MAP_PRIVATE` mapping: clean pages shared through the page cache |
| userfaultfd pager | Remote or cold host | Lazy faults served from cache, peer, then the chunk store |

`UFFDIO_COPY` creates private pages, so the uffd path does not share memory between siblings. Once an image is fully materialized locally, later forks use the File path.

The pager records the fault order of the first restore and prefetches it for the next ones. Chunk size for transfer (2 MiB) is independent of the fault size (4 KiB).

```go
type PageSource interface {
    ReadChunk(ctx context.Context, id ChunkID, dst []byte) error
}
```

## 6. Storage: `blockd`

A copy-on-write block device server in Go, exposed to Firecracker through ublk (NBD fallback for development).

- Read path: overlay → parent manifests (flattened index) → cache → peer → chunk store.
- Write path: append-only local log + extent index; `fsync` semantics preserved.
- Snapshot: freeze the index, swap in an empty overlay. O(dirty), no data copy.
- Content-addressed chunks, zero elision, zstd, deduplication across branches. The Mac's SSD is the binding limit: per-store quota and aggressive GC.
- GC: mark from live Cuts and Branches, with a grace period. Never refcount across a network.

**Durability contract:** a live Branch tolerates a process crash, not a host loss. A committed and uploaded Cut tolerates a host loss. The API reports which of the two a Cut has reached (`committed`, `durable`).

## 7. Network: `netfabric`

Every Branch has the **same** guest IPs and MACs as its parent, so open connections stay valid. Isolation therefore happens on the host.

- One network namespace and one virtual switch per (branch, host). Every frame is tagged with a `world_id`.
- v1: userspace switch in Go over TAP, host-to-host tunnel over UDP.
- v2 (stretch): eBPF fast path for same-host traffic.
- Fault hooks in the switch: delay, loss, reorder, partition, bandwidth, all seeded.
- Optional capture ring per world (pcapng) for diffing.

## 8. The world seal: `sealgw`

A fork of production-like state must never charge a real card or send a real email.

| Mode | Behaviour |
|---|---|
| `deny` (default) | RST / NXDOMAIN, every attempt logged |
| `stub` | Declarative HTTP and DNS fakes |
| `replay` | Serves responses recorded in the parent |
| `allow` | Explicit allowlist, flagged in the UI |

TLS record/replay needs an Everett CA installed in the guest and is opt-in. Connections to the outside that were open at cut time are reset in Branches.

## 9. Making clones coherent

Restoring the same memory twice creates real hazards:

| Hazard | Handling |
|---|---|
| Identical RNG state (keys, nonces, UUIDs) | VMGenID reseed on supported kernels; guestd reseeds and notifies hooks. Userspace CSPRNG state may remain duplicated: documented |
| Wall clock jumps, leases expire | Per-world policy: step to real time, or resume from cut time |
| vsock connections reset on restore | guestd protocol is reconnect-first and idempotent |
| CPU or interrupt controller mismatch | Both Linux VMs share one CPU; fingerprint (CPU, GIC version, kernels, Firecracker) stored in the Cut and checked on placement |
| arm64 timers | No x86 kvm-clock: verify guest monotonic and wall clock behaviour across restore in week 1 |

## 10. Control plane

- `etcd-io/raft` with an embedded KV (Pebble), 3 replicas. Consensus is reused; the state machine is ours.
- All mutations are idempotent commands carrying a request ID.
- Host leases with fencing epochs. A fenced host must kill its VMs.
- Placement score: chunk locality, free RAM, anti-affinity, CPU fingerprint.
- Admission control on **worst-case divergence**, with per-world memory quotas. Overcommit is explicit.

```proto
service Worlds {
  rpc Create(CreateWorldRequest)   returns (Operation);
  rpc Checkpoint(CheckpointRequest) returns (Operation);
  rpc Fork(ForkRequest)            returns (Operation);   // cut_id, count
  rpc Watch(WatchRequest)          returns (stream Event);
}
service HostAgent {
  rpc Session(stream HostMsg) returns (stream CtrlMsg);   // cut phases, placement
}
```

## 11. Experiment engine

```yaml
base: shop@pre-migration
matrix:
  migration: [expand_contract.sql, rename_in_place.sql]
  fault: [none, partition_db, kill_leader]
steps:
  - exec: { vm: cp, cmd: "kubectl apply -f v2/" }
  - load: { script: checkout.yaml, duration: 60s }
oracles:
  - exec: { vm: db, cmd: "check-ledger.sh" }        # non-zero = violation
  - http: { url: "http://shop/health", expect: 200 }
  - log:  { deny: "panic:|data corruption" }
```

Outputs per branch: verdict, timeline, logs, disk diff (changed files via a read-only mount of the frozen image), egress attempts. `everett bisect` searches a sequence of steps by forking from intermediate Cuts instead of replaying from zero.

## 12. Repository layout

```
cmd/{everett,everettd,everett-host}
internal/control/{raft,fsm,scheduler,gc}
internal/cut/            coordinator + participant state machines
internal/vmm/            Firecracker driver, jailer
internal/pager/          uffd, prefetch
internal/block/          ublk, overlay, manifests
internal/chunk/          CAS, cache, S3, peer transfer
internal/netfabric/      switch, tunnel, faults
internal/seal/
internal/experiment/
guest/guestd/            Rust
spec/cut.tla
bench/  test/e2e/  docs/adr/
```

## 13. Testing

- TLA+ model of the cut protocol, including coordinator and host failures.
- Property tests for block overlay and manifests against a flat reference model.
- **Consistency torture test:** a token-passing and bank-transfer workload across VMs; fork thousands of times at random instants; every Branch must conserve the total.
- Crash injection on host agent and control plane at every cut phase.
- `-race`, fuzzing of manifest and wire decoders.

## 14. Targets (to be measured, not claimed)

| Metric | Target |
|---|---|
| Fork, same host, warm, 1 VM of 1 GiB | < 500 ms to resume |
| World pause, 5 VMs, 2 Linux VMs, incremental | p99 < 2 s |
| 10 branches of a 5-VM, 4 GiB world | < 16 GiB resident at idle |
| Consistency violations over 10,000 forks | 0 |

## 15. Security

Jailer, seccomp and cgroups per VM; mTLS between components; chunks verified by hash on read. Memory images contain secrets: encrypt at rest, scope deduplication per tenant, restrict Cut access like production access. v1 assumes a trusted operator.
