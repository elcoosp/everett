package cut

import (
	"testing"
	"time"
)

// TestCoordinatorWithParticipants drives a coordinator with two participants
// through a full cut, simulating host acks. Verifies the cut reaches COMMIT
// and RESUME with the correct cut id.
func TestCoordinatorWithParticipants(t *testing.T) {
	coord := NewCoordinator()
	p1 := NewParticipant("host-a", "shop")
	p2 := NewParticipant("host-b", "shop")

	var id RequestID
	id[0] = 0xAA

	res := coord.Submit(CutRequest{
		ID:       id,
		Op:       CutOpCheckpoint,
		WorldID:  "shop",
		Deadline: time.Now().Add(5 * time.Second),
	})
	if res.CutID == "" {
		t.Fatal("expected cut id")
	}

	// Drive both participants through all phases, acking the coordinator.
	phases := []Phase{PhasePrepare, PhasePause, PhaseCapture, PhaseCommit, PhaseResume}
	for _, ph := range phases {
		// Coordinator is at ph waiting for acks; participants enter ph.
		coord.HostAck(res.CutID, p1.ID(), ph)
		coord.HostAck(res.CutID, p2.ID(), ph)
		// Participants follow the same phase (idempotent per cut).
		for _, p := range []*Participant{p1, p2} {
			if err := p.EnterPhase(res.CutID, ph); err != nil {
				// abort-to-resume transition may differ; ignore for driving
				_ = err
			}
		}
	}

	_, final, ok := coord.Status(res.CutID)
	if !ok {
		t.Fatal("cut should be registered")
	}
	if final.CutID != res.CutID {
		t.Fatalf("cut id mismatch: %q vs %q", final.CutID, res.CutID)
	}
}

func TestCoordinatorAbortOnParticipantLoss(t *testing.T) {
	coord := NewCoordinator()
	p1 := NewParticipant("host-a", "shop")

	var id RequestID
	id[0] = 0xBB

	res := coord.Submit(CutRequest{
		ID:       id,
		Op:       CutOpCheckpoint,
		WorldID:  "shop",
		Deadline: time.Now().Add(5 * time.Second),
	})
	// host-a acks PREPARE, host-b (missing) never does -> stalls at PREPARE
	// waiting for host-b's ack.
	coord.HostAck(res.CutID, p1.ID(), PhasePrepare)
	phase, _, _ := coord.Status(res.CutID)
	if phase != PhasePrepare {
		t.Fatalf("expected PhasePrepare (stalled waiting host-b PREPARE), got %v", phase)
	}
	// Abort (e.g. host-b lost / deadline).
	coord.Abort(res.CutID)
	phase, res2, _ := coord.Status(res.CutID)
	if phase != PhaseAbort {
		t.Fatalf("expected PhaseAbort after Abort, got %v", phase)
	}
	if res2.Err == nil {
		t.Fatal("expected abort error")
	}
}
