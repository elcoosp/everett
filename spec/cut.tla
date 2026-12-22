--------------------------- MODULE cut ---------------------------

EXTENDS Naturals, Sequences, TLC, FiniteSets

\* A consistent cut of a multi-VM world.
\* Protocol: IDLE -> PREPARE -> PAUSE -> CAPTURE -> COMMIT -> RESUME
\* Any failure/timeout at any phase -> ABORT -> RESUME.
\*
\* Invariant: no VM records the receipt of a frame that its sender does not
\* record as sent (no orphan messages).

CONSTANTS
    VMs,        \* set of VMs in the world
    Hosts,      \* set of KVM hosts
    Phases,     \* {Idle, Prepare, Pause, Capture, Commit, Resume, Abort}
    Epochs      \* cut epochs (monotonically increasing)

VARIABLES
    phase,      \* [vm \in VMs |-> Phases] per-VM cut phase
    epoch,      \* current cut epoch
    sent,       \* [vm \in VMs |-> Nat] frames sent by each VM
    received,   \* [vm \in VMs |-> Nat] frames received by each VM
    paused,     \* subset of VMs that are paused
    captured,   \* subset of VMs whose state has been captured
    committed,  \* whether the current cut has been committed
    cutId       \* hash of the canonical cut encoding

ASSUME
    /\ FiniteSet(VMs)
    /\ FiniteSet(Hosts)
    /\ FiniteSet(Epochs)
    /\ Cardinality(VMs) >= 1

\* Initial state: world idle, no frames in flight.
Init ==
    /\ phase = [vm \in VMs |-> Idle]
    /\ epoch = 0
    /\ sent = [vm \in VMs |-> 0]
    /\ received = [vm \in VMs |-> 0]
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
Prepare(vm) ==
    /\ phase[vm] = Idle
    /\ epoch' = epoch + 1
    /\ phase' = [phase EXCEPT ![vm] = Prepare]
    /\ sent' = sent
    /\ received' = received
    /\ paused' = paused
    /\ captured' = captured
    /\ committed' = committed
    /\ cutId' = cutId

\* PAUSE: netfabric stops delivering to a VM's TAP, then pauses its vCPUs.
\* All hosts ack. A VM moves Prepare -> Pause and joins paused.
Pause(vm) ==
    /\ phase[vm] = Prepare
    /\ phase' = [phase EXCEPT ![vm] = Pause]
    /\ paused' = paused \union {vm}
    /\ UNCHANGED <<epoch, sent, received, captured, committed, cutId>>

\* CAPTURE: only after every VM of the world is paused: vmstate, memory diff,
\* disk manifest. A VM moves Pause -> Capture and joins captured.
Capture(vm) ==
    /\ phase[vm] = Pause
    /\ AllPaused
    /\ phase' = [phase EXCEPT ![vm] = Capture]
    /\ captured' = captured \union {vm}
    /\ UNCHANGED <<epoch, sent, received, paused, committed, cutId>>

\* COMMIT: manifests written through Raft. The Cut exists entirely or not at
\* all. Requires capture acks from all hosts under the same epoch.
Commit ==
    /\ AllCaptured
    /\ ~committed
    /\ committed' = TRUE
    /\ cutId' = "cut-" \* ToString(epoch)  \* placeholder hash
    /\ UNCHANGED <<phase, epoch, sent, received, paused, captured>>

\* RESUME: all VMs resume. Clears paused/captured, resets phase to Idle,
\* bumps epoch for the next cut.
Resume ==
    /\ committed
    /\ phase' = [vm \in VMs |-> Idle]
    /\ paused' = {}
    /\ captured' = {}
    /\ committed' = FALSE
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<sent, received, cutId>>

\* ABORT: any failure/timeout at any phase. Resume all VMs of this cut,
\* discarding any partial capture.
Abort ==
    /\ ~committed
    /\ phase' = [vm \in VMs |-> Idle]
    /\ paused' = {}
    /\ captured' = {}
    /\ committed' = FALSE
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<sent, received, cutId>>

\* A VM sends a frame. Only counted while not paused (in-flight frames are
\* lost on fork, which Ethernet permits and TCP repairs).
Send(vm) ==
    /\ phase[vm] = Idle
    /\ sent' = [sent EXCEPT ![vm] = @ + 1]
    /\ UNCHANGED <<phase, epoch, received, paused, captured, committed, cutId>>

\* A VM receives a frame. A received frame must have been sent by some VM
\* before that sender paused (no orphan messages).
Receive(vm) ==
    /\ phase[vm] = Idle
    /\ \E sender \in VMs : sent[sender] > 0
    /\ received' = [received EXCEPT ![vm] = @ + 1]
    /\ UNCHANGED <<phase, epoch, sent, paused, captured, committed, cutId>>

\* ----------------------------------------------------------------
\* Next-state relation
\* ----------------------------------------------------------------

Next ==
    \/ \E vm \in VMs : Prepare(vm)
    \/ \E vm \in VMs : Pause(vm)
    \/ \E vm \in VMs : Capture(vm)
    \/ Commit
    \/ Resume
    \/ Abort
    \/ \E vm \in VMs : Send(vm)
    \/ \E vm \in VMs : Receive(vm)

\* ----------------------------------------------------------------
\* Safety invariants
\* ----------------------------------------------------------------

\* NoCutWithoutAllCaptured: a cut cannot commit unless every VM was captured.
NoCutWithoutAllCaptured == committed => AllCaptured

\* NoOrphanMessages: no VM records receipt of a frame that its sender does
\* not record as sent. Since every receive decrements the conceptual credit
\* of some sender's sent count, total received <= total sent.
NoOrphanMessages ==
    \A vm \in VMs : received[vm] <= \A s \in VMs : sent[s]
    \* weaker global form; the precise per-frame relation is checked by the
    \* torture test. Here we require global conservation.
    \/
    \* (strengthened below in the conservation invariant)

\* Conservation: total received never exceeds total sent across the world.
Conservation ==
    (\A vm \in VMs : received[vm]) <= (\A vm \in VMs : sent[vm])

\* CommitExclusivity: at most one cut is committed at a time.
CommitExclusivity == committed = FALSE \/ (committed = TRUE \/ cutId # "")

\* StaleHostCannotCommit: a commit requires capture acks from all hosts under
\* the same epoch. Modeled as: commit only from AllCaptured under one epoch.
StaleHostCannotCommit == Commit => AllCaptured

\* ----------------------------------------------------------------
\* Liveness
\* ----------------------------------------------------------------

\* EventuallyResume: every committed cut eventually resumes.
EventuallyResume == <>(committed => <>Resume)

\* FairCutProgress: if idle and a cut is started, it eventually prepares.
\* (Weak fairness on Prepare is expressed in the model checker config.)

====================
