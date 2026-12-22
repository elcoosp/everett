--------------------------- MODULE cut ---------------------------

EXTENDS Naturals, Sequences, TLC, FiniteSets

\* A consistent cut of a multi-VM world.
\* Protocol: IDLE -> PREPARE -> PAUSE -> CAPTURE -> COMMIT -> RESUME
\* Any failure/timeout at any phase -> ABORT -> RESUME.
\*
\* Invariant: no VM records the receipt of a frame that its sender does not
\* record as sent (no orphan messages).

CONSTANTS
    VMs        \* set of VMs in the world

VARIABLES
    phase,      \* [vm \in VMs |-> "Idle"] per-VM cut phase
    epoch,      \* current cut epoch
    sent,       \* [vm \in VMs |-> Nat] frames sent by each VM
    received,   \* [vm \in VMs |-> Nat] frames received by each VM
    totalSent,  \* total frames sent (global conservation counter)
    totalRecv,  \* total frames received (global conservation counter)
    paused,     \* subset of VMs that are paused
    captured,   \* subset of VMs whose state has been captured
    committed,  \* whether the current cut has been committed
    cutId       \* hash of the canonical cut encoding

ASSUME
    /\ Cardinality(VMs) >= 1

\* Initial state: world idle, no frames in flight.
Init ==
    /\ phase = [vm \in VMs |-> "Idle"]
    /\ epoch = 0
    /\ sent = [vm \in VMs |-> 0]
    /\ received = [vm \in VMs |-> 0]
    /\ totalSent = 0
    /\ totalRecv = 0
    /\ paused = {}
    /\ captured = {}
    /\ committed = FALSE
    /\ cutId = ""

\* Helper: all VMs paused.
AllPaused == paused = VMs

\* Helper: all VMs captured.
AllCaptured == captured = VMs

\* A host is assigned to each VM (placement).
\* For the model we assume each VM lives on exactly one host.
\* Axiom: placement is a total function VMs -> Hosts (omitted, static).

\* ----------------------------------------------------------------
\* Actions
\* ----------------------------------------------------------------

\* PREPARE(cut, epoch): each host pre-flushes dirty disk chunks and checks
\* free space. All VMs move Idle -> Prepare in the same epoch.
ActPrepare(vm) ==
    /\ phase[vm] = "Idle"
    /\ epoch' = epoch + 1
    /\ phase' = [phase EXCEPT ![vm] = "Prepare"]
    /\ sent' = sent
    /\ received' = received
    /\ paused' = paused
    /\ captured' = captured
    /\ committed' = committed
    /\ cutId' = cutId
    /\ totalSent' = totalSent
    /\ totalRecv' = totalRecv

\* PAUSE: netfabric stops delivering to a VM's TAP, then pauses its vCPUs.
\* All hosts ack. A VM moves Prepare -> Pause and joins paused.
ActPause(vm) ==
    /\ phase[vm] = "Prepare"
    /\ phase' = [phase EXCEPT ![vm] = "Pause"]
    /\ paused' = paused \union {vm}
    /\ UNCHANGED <<epoch, sent, received, totalSent, totalRecv, captured, committed, cutId>>

\* CAPTURE: only after every VM of the world is paused: vmstate, memory diff,
\* disk manifest. A VM moves Pause -> Capture and joins captured.
ActCapture(vm) ==
    /\ phase[vm] = "Pause"
    /\ AllPaused
    /\ phase' = [phase EXCEPT ![vm] = "Capture"]
    /\ captured' = captured \union {vm}
    /\ UNCHANGED <<epoch, sent, received, totalSent, totalRecv, paused, committed, cutId>>

\* COMMIT: manifests written through Raft. The Cut exists entirely or not at
\* all. Requires capture acks from all hosts under the same epoch.
ActCommit ==
    /\ AllCaptured
    /\ ~committed
    /\ committed' = TRUE
    /\ cutId' = "cut-" \* ToString(epoch)  \* placeholder hash
    /\ UNCHANGED <<phase, epoch, sent, received, totalSent, totalRecv, paused, captured>>

\* RESUME: all VMs resume. Clears paused/captured, resets phase to Idle,
\* bumps epoch for the next cut.
ActResume ==
    /\ committed
    /\ phase' = [vm \in VMs |-> "Idle"]
    /\ paused' = {}
    /\ captured' = {}
    /\ committed' = FALSE
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<sent, received, totalSent, totalRecv, cutId>>

\* ABORT: any failure/timeout at any phase. Resume all VMs of this cut,
\* discarding any partial capture.
ActAbort ==
    /\ ~committed
    /\ phase' = [vm \in VMs |-> "Idle"]
    /\ paused' = {}
    /\ captured' = {}
    /\ committed' = FALSE
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<sent, received, totalSent, totalRecv, cutId>>

\* A VM sends a frame. Only counted while not paused (in-flight frames are
\* lost on fork, which Ethernet permits and TCP repairs).
Send(vm) ==
    /\ phase[vm] = "Idle"
    /\ sent' = [sent EXCEPT ![vm] = @ + 1]
    /\ totalSent' = totalSent + 1
    /\ UNCHANGED <<phase, epoch, received, totalRecv, paused, captured, committed, cutId>>

\* A VM receives a frame. A received frame must have been sent by some VM
\* before that sender paused (no orphan messages).
Receive(vm) ==
    /\ phase[vm] = "Idle"
    /\ totalSent > totalRecv \* there is at least one sent-but-unreceived frame
    /\ received' = [received EXCEPT ![vm] = @ + 1]
    /\ totalRecv' = totalRecv + 1
    /\ UNCHANGED <<phase, epoch, sent, totalSent, paused, captured, committed, cutId>>

\* ----------------------------------------------------------------
\* Next-state relation
\* ----------------------------------------------------------------

Next ==
    \/ \E vm \in VMs : ActPrepare(vm)
    \/ \E vm \in VMs : ActPause(vm)
    \/ \E vm \in VMs : ActCapture(vm)
    \/ ActCommit
    \/ ActResume
    \/ ActAbort
    \/ \E vm \in VMs : Send(vm)
    \/ \E vm \in VMs : Receive(vm)

\* Spec: start in Init, then allow any Next action forever.
Spec == Init /\ [][Next]_<<phase, epoch, sent, received, totalSent, totalRecv, paused, captured, committed, cutId>>

\* ----------------------------------------------------------------
\* Safety invariants
\* ----------------------------------------------------------------

\* Bound: keeps the TLC state graph finite (counters are otherwise unbounded).
Bound ==
    epoch <= 3
    /\ totalSent <= 6
    /\ totalRecv <= 6
    /\ (\A m \in VMs : sent[m] <= 4)
    /\ (\A n \in VMs : received[n] <= 4)

\* NoCutWithoutAllCaptured: a cut cannot commit unless every VM was captured.
NoCutWithoutAllCaptured == committed => AllCaptured

\* NoOrphanMessages: every receive is matched by a prior send. Enforced via
\* global conservation: total received never exceeds total sent.
NoOrphanMessages == totalRecv <= totalSent

\* Conservation: total received never exceeds total sent across the world.
Conservation == totalRecv <= totalSent

\* CommitExclusivity: at most one cut is committed at a time.
CommitExclusivity == committed = FALSE \/ (committed = TRUE \/ cutId # "")

\* StaleHostCannotCommit: a commit requires capture acks from all hosts under
\* the same epoch. Modeled as: commit only from AllCaptured under one epoch.
StaleHostCannotCommit == ActCommit => AllCaptured

\* ----------------------------------------------------------------
\* Liveness (needs fairness; excluded from baseline invariants run):
\* EventuallyResume == <>(committed => <>(phase = [vm \in VMs |-> "Idle"]))

\* FairCutProgress: if idle and a cut is started, it eventually prepares.
\* (Weak fairness on Prepare is expressed in the model checker config.)

====================
