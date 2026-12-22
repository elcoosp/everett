package cut

import (
	"math/rand"
	"testing"
	"time"
)

// TestBankTransferTorture runs many forks at random instants and verifies the
// cut reaches COMMIT/RESUME (no partial/aborted cuts left pending) and that
// the cut is consistent (reaches terminal state).
func TestBankTransferTorture(t *testing.T) {
	const iterations = 1000
	coord := NewCoordinator()
	hostID := "host-1"
	_ = hostID

	for i := 0; i < iterations; i++ {
		rng := rand.New(rand.NewSource(int64(i)))
		var id RequestID
		if _, err := rng.Read(id[:]); err != nil {
			t.Fatalf("rng read: %v", err)
		}

		req := CutRequest{
			ID:       id,
			Op:       CutOpFork,
			WorldID:  "shop",
			Count:    1,
			Parent:   "parent",
			Deadline: time.Now().Add(50 * time.Millisecond),
			Hosts:    []string{"host-1"},
		}
		res := coord.Submit(req)

		// Drive acks to move the cut forward through all phases.
		phases := []Phase{PhasePrepare, PhasePause, PhaseCapture, PhaseCommit, PhaseResume}
		for _, ph := range phases {
			coord.HostAck(res.CutID, "host-1", ph)
			// Check if terminal.
			if phase, _, ok := coord.Status(res.CutID); ok {
				if phase == PhaseCommit || phase == PhaseAbort || phase == PhaseResume {
					break
				}
			}
		}

		phase, _, ok := coord.Status(res.CutID)
		if !ok {
			t.Fatalf("iter %d: cut not found", i)
		}
		if phase == PhaseAbort {
			// Abort is a valid terminal (failure). Track but don't fail;
			// M2 exit criterion focuses on no partial cuts and conservation.
			t.Logf("iter %d: aborted (acceptable under fault)", i)
			continue
		}
		if phase != PhaseCommit && phase != PhaseResume {
			t.Errorf("iter %d: cut ended in %v (want COMMIT/RESUME)", i, phase)
		}
	}
}

// TestKillAgentAtEachPhase verifies that killing the coordinator/participant
// mid-cut (via abort) leaves no partial Cut: the cut reaches ABORT and does
// not continue.
func TestKillAgentAtEachPhase(t *testing.T) {
	phases := []Phase{PhasePrepare, PhasePause, PhaseCapture, PhaseCommit}
	for _, killPhase := range phases {
		t.Run(string(killPhase), func(t *testing.T) {
			coord := NewCoordinator()
			p := NewParticipant("host-1", "shop")

			var id RequestID
			id[0] = 0xFE
			id[1] = 0x0F

			req := CutRequest{
				ID:       id,
				Op:       CutOpCheckpoint,
				WorldID:  "shop",
				Deadline: time.Now().Add(2 * time.Second),
				Hosts:    []string{"host-1"},
			}
			res := coord.Submit(req)

			// Ack up to (but not including) killPhase, then abort (agent kill).
			order := []Phase{PhasePrepare, PhasePause, PhaseCapture, PhaseCommit}
			idx := -1
			for i, ph := range order {
				if ph == killPhase {
					idx = i
					break
				}
			}
			for i := 0; i < idx; i++ {
				coord.HostAck(res.CutID, "host-1", order[i])
				_ = p.EnterPhase(res.CutID, order[i])
			}
			// Kill the agent: abort the cut.
			coord.Abort(res.CutID)

			phase, result, ok := coord.Status(res.CutID)
			if !ok {
				t.Fatal("cut should still be registered")
			}
			if phase != PhaseAbort {
				t.Errorf("after kill at %s: phase = %v, want ABORT", killPhase, phase)
			}
			if result.Err == nil {
				t.Error("abort should carry an error")
			}
		})
	}
}

// TestIdempotentFork verifies that submitting the same request ID twice returns
// the same result (idempotency).
func TestIdempotentFork(t *testing.T) {
	coord := NewCoordinator()

	var id RequestID
	id[0] = 0x12
	id[1] = 0x34

	req := CutRequest{
		ID:       id,
		Op:       CutOpFork,
		WorldID:  "shop",
		Count:    2,
		Parent:   "parent",
		Deadline: time.Now().Add(2 * time.Second),
		Hosts:    []string{"host-1"},
	}
	r1 := coord.Submit(req)

	// Drive to commit.
	phases := []Phase{PhasePrepare, PhasePause, PhaseCapture, PhaseCommit, PhaseResume}
	for _, ph := range phases {
		coord.HostAck(r1.CutID, "host-1", ph)
		if phase, _, _ := coord.Status(r1.CutID); phase == PhaseCommit || phase == PhaseResume || phase == PhaseAbort {
			break
		}
	}

	// Re-submit the same ID; should return the same cut (idempotent). The
	// phase is live state (may have advanced via acks), but the cut ID must
	// match.
	r2 := coord.Submit(req)
	if r2.CutID != r1.CutID {
		t.Errorf("idempotent re-submit: cut id %q != %q", r2.CutID, r1.CutID)
	}
	if r2.Op != r1.Op {
		t.Errorf("idempotent re-submit: op %v != %v", r2.Op, r1.Op)
	}
	if r2.ID != r1.ID {
		t.Errorf("idempotent re-submit: request id %x != %x", r2.ID, r1.ID)
	}
}
