package cut

import "testing"

func TestParticipantFollowsPhaseOrder(t *testing.T) {
	p := NewParticipant("host-a", "shop")
	cutID := "cut-1"

	phases := []Phase{PhasePrepare, PhasePause, PhaseCapture, PhaseCommit, PhaseResume}
	for _, ph := range phases {
		if err := p.EnterPhase(cutID, ph); err != nil {
			t.Fatalf("enter %s: %v", ph, err)
		}
		got, err := p.ack(cutID)
		if err != nil {
			t.Fatal(err)
		}
		if got != ph {
			t.Fatalf("ack for %s = %s, want %s", ph, got, ph)
		}
	}
}

func TestParticipantRejectsIllegalTransition(t *testing.T) {
	p := NewParticipant("host-a", "shop")
	// Skip PREPARE -> PAUSE should be rejected from IDLE.
	if err := p.EnterPhase("c1", PhasePause); err == nil {
		t.Fatal("expected error entering PAUSE from IDLE")
	}
}

func TestParticipantIdempotentAck(t *testing.T) {
	p := NewParticipant("host-a", "shop")
	cutID := "cut-1"
	if err := p.EnterPhase(cutID, PhasePrepare); err != nil {
		t.Fatal(err)
	}
	if err := p.EnterPhase(cutID, PhasePrepare); err != nil {
		t.Fatalf("second ack should be idempotent: %v", err)
	}
}

func TestParticipantAbortFromAnyPhase(t *testing.T) {
	p := NewParticipant("host-a", "shop")
	// Enter CAPTURE in order, then abort.
	for _, ph := range []Phase{PhasePrepare, PhasePause, PhaseCapture} {
		if err := p.EnterPhase("c1", ph); err != nil {
			t.Fatalf("enter %s: %v", ph, err)
		}
	}
	if err := p.EnterPhase("c1", PhaseAbort); err != nil {
		t.Fatalf("abort from CAPTURE should be allowed: %v", err)
	}
}
