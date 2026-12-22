# ADR-0001: Consistent cut protocol

## Status
Accepted (M0)

## Context
Everett's core is a causally consistent checkpoint of a multi-VM world (docs/architecture.md §4). The cut protocol must guarantee the invariant that no VM records receipt of a frame its sender does not record as sent (no orphan messages), and must tolerate coordinator and host failures without leaving partial cuts.

## Decision
Adopt a coordinator-driven, epoch-based 2-phase-cut state machine:
IDLE → PREPARE → PAUSE → CAPTURE → COMMIT → RESUME, with ABORT → RESUME on any failure/timeout.

- PREPARE(cut, epoch): hosts pre-flush dirty chunks and check free space.
- PAUSE: netfabric stops frame delivery to a VM's TAP, then pauses vCPUs; all hosts ack.
- CAPTURE: only after every VM is paused; vmstate + memory diff + disk manifest captured.
- COMMIT: manifests written through Raft; the Cut exists entirely or not at all.
- RESUME: all VMs resume; epoch bumps for the next cut.

Failure rules: each PAUSE carries a deadline; a host that loses the coordinator aborts and resumes its VMs; a commit requires capture acks from all hosts under the same epoch, so a stale host cannot complete an old cut.

## Rationale
Pausing all VMs before capturing any (and resuming none until all are captured) gives a consistent cut: any frame received in a captured state was sent before its sender paused. Frames sent but not delivered are lost on fork, which Ethernet permits and TCP repairs by retransmission. Epochs + fencing prevent stale hosts from committing old cuts. Raft commits make the Cut atomic.

## Consequences
- Full memory dumps are too slow; dirty-page tracking + Firecracker diff snapshots to tmpfs, chunked and uploaded after RESUME (M0 spike to verify Firecracker diff snapshot maturity).
- A live Branch tolerates process crash, not host loss; a committed+uploaded Cut tolerates host loss.
- The protocol is specified in TLA+ (spec/cut.tla) and validated with TLC before Go implementation.

## Related
spec/cut.tla, docs/architecture.md §4, internal/cut/
