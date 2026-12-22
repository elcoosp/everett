package fsm

import (
	"testing"
)

// baseStateMachine is a simple concrete state machine for testing the FSM wrapper.
type baseStateMachine struct {
	counts map[string]int
}

func newBaseStateMachine() *baseStateMachine {
	return &baseStateMachine{counts: map[string]int{}}
}

func (s *baseStateMachine) Apply(cmd Command) ApplyResult {
	s.counts[string(cmd.Op)]++
	return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID}
}

func (s *baseStateMachine) Snapshot() Snapshot {
	return Snapshot{byte(0)}
}

func (s *baseStateMachine) Restore(Snapshot) error { return nil }

func TestFSMIdempotentApply(t *testing.T) {
	sm := newBaseStateMachine()
	f := NewFSM(sm)

	var id RequestID
	id[0] = 42

	cmd := Command{ID: id, Op: OpCreateWorld, WorldID: "w1"}
	r1 := f.Apply(cmd)
	r2 := f.Apply(cmd) // duplicate

	if r1.Op != OpCreateWorld {
		t.Errorf("first op = %v, want CreateWorld", r1.Op)
	}
	if r2.Op != OpCreateWorld {
		t.Errorf("dup op = %v, want CreateWorld", r2.Op)
	}
	// The underlying state machine should only have been applied once.
	if sm.counts[string(OpCreateWorld)] != 1 {
		t.Errorf("base state machine applied %d times, want 1", sm.counts[string(OpCreateWorld)])
	}
}

func TestFSMDifferentOps(t *testing.T) {
	sm := newBaseStateMachine()
	f := NewFSM(sm)

	for i, op := range []Op{OpCreateWorld, OpCheckpoint, OpFork} {
		var id RequestID
		id[0] = byte(i + 1)
		f.Apply(Command{ID: id, Op: op, WorldID: "w"})
	}
	// Each op should have been applied once.
	for _, op := range []Op{OpCreateWorld, OpCheckpoint, OpFork} {
		if sm.counts[string(op)] != 1 {
			t.Errorf("op %s applied %d times, want 1", op, sm.counts[string(op)])
		}
	}
}

func TestFSMSnapshotRoundtrip(t *testing.T) {
	sm := newBaseStateMachine()
	f := NewFSM(sm)
	var id RequestID
	id[0] = 7
	f.Apply(Command{ID: id, Op: OpCreateWorld, WorldID: "w1"})

	snap := f.Snapshot()
	if len(snap) == 0 {
		t.Error("snapshot is empty")
	}
	// Restore into a new FSM.
	sm2 := newBaseStateMachine()
	f2 := NewFSM(sm2)
	if err := f2.Restore(snap); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	// After restore, dedup cache should be cleared, so re-applying the same
	// request ID should execute again.
	f2.Apply(Command{ID: id, Op: OpCreateWorld, WorldID: "w1"})
	if sm2.counts[string(OpCreateWorld)] != 1 {
		t.Errorf("post-restore apply count = %d, want 1", sm2.counts[string(OpCreateWorld)])
	}
}
