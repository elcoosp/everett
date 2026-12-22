package cut

import (
	"testing"
	"time"
)

func TestCoordinatorCheckpointFullCycle(t *testing.T) {
	c := NewCoordinator()

	var id RequestID
	id[0] = 0x01

	// Submit with no hosts -> stalls at PREPARE (allAcked returns false).
	res := c.Submit(CutRequest{
		ID:      id,
		Op:      CutOpCheckpoint,
		WorldID: "shop",
		Name:    "pre-migration",
	})
	if res.Phase != PhasePrepare {
		t.Fatalf("expected PhasePrepare after submit with no hosts, got %v", res.Phase)
	}

	phase, _, ok := c.Status(res.CutID)
	if !ok {
		t.Fatal("cut should be registered")
	}
	if phase != PhasePrepare {
		t.Fatalf("expected PhasePrepare, got %v", phase)
	}

	// Add hosts and drive acks through all phases -> COMMIT.
	inst, ok := c.cuts[res.CutID]
	if !ok {
		t.Fatalf("cut %q not found", res.CutID)
	}
	inst.hosts = []string{"host-a", "host-b"}

	// PREPARE acks -> PAUSE
	c.HostAck(res.CutID, "host-a", PhasePrepare)
	c.HostAck(res.CutID, "host-b", PhasePrepare)
	phase, _, _ = c.Status(res.CutID)
	if phase != PhasePause {
		t.Fatalf("expected PhasePause after PREPARE acks, got %v", phase)
	}

	// PAUSE acks -> CAPTURE
	c.HostAck(res.CutID, "host-a", PhasePause)
	c.HostAck(res.CutID, "host-b", PhasePause)
	phase, _, _ = c.Status(res.CutID)
	if phase != PhaseCapture {
		t.Fatalf("expected PhaseCapture after PAUSE acks, got %v", phase)
	}

	// CAPTURE acks -> COMMIT -> RESUME
	c.HostAck(res.CutID, "host-a", PhaseCapture)
	c.HostAck(res.CutID, "host-b", PhaseCapture)
	phase, res2, _ := c.Status(res.CutID)
	if phase != PhaseResume {
		t.Fatalf("expected PhaseResume after CAPTURE acks, got %v", phase)
	}
	if res2.CutID != res.CutID {
		t.Fatal("cut id should be set at commit")
	}
}

func TestCoordinatorAbortOnTimeout(t *testing.T) {
	c := NewCoordinator()

	var id RequestID
	id[0] = 0x02

	// Past deadline -> abort immediately.
	res := c.Submit(CutRequest{
		ID:       id,
		Op:       CutOpCheckpoint,
		WorldID:  "shop",
		Deadline: time.Now().Add(-time.Second),
	})
	if res.Phase != PhaseAbort {
		t.Fatalf("expected PhaseAbort for past-deadline cut, got %v", res.Phase)
	}
	if res.Err == nil {
		t.Fatal("expected abort error")
	}
}

func TestCoordinatorIdempotency(t *testing.T) {
	c := NewCoordinator()

	var id RequestID
	id[0] = 0x03

	r1 := c.Submit(CutRequest{
		ID:      id,
		Op:      CutOpCheckpoint,
		WorldID: "shop",
	})
	r2 := c.Submit(CutRequest{
		ID:      id,
		Op:      CutOpCheckpoint,
		WorldID: "shop",
	})
	if r1.CutID != r2.CutID {
		t.Fatal("duplicate request id should return same cut")
	}
}

func TestCoordinatorList(t *testing.T) {
	c := NewCoordinator()

	var id1, id2 RequestID
	id1[0] = 0x10
	id2[0] = 0x11

	c.Submit(CutRequest{ID: id1, Op: CutOpCheckpoint, WorldID: "shop"})
	c.Submit(CutRequest{ID: id2, Op: CutOpCheckpoint, WorldID: "shop"})

	cuts := c.List("shop")
	if len(cuts) != 2 {
		t.Fatalf("expected 2 cuts for shop, got %d", len(cuts))
	}
}

func TestCoordinatorRejectsStaleHostAck(t *testing.T) {
	coord := NewCoordinator()

	var id RequestID
	id[0] = 0xCC

	res := coord.Submit(CutRequest{
		ID:      id,
		Op:      CutOpCheckpoint,
		WorldID: "shop",
	})
	// Coordinator at PREPARE waiting for acks. A PAUSE ack from a host that
	// never acked PREPARE is stale and must be rejected.
	inst, ok := coord.cuts[res.CutID]
	if !ok {
		t.Fatal("cut not registered")
	}
	inst.hosts = []string{"host-a"}
	coord.HostAck(res.CutID, "host-a", PhasePause)
	phase, _, _ := coord.Status(res.CutID)
	if phase != PhasePrepare {
		t.Fatalf("stale PAUSE ack should be rejected, stayed at %v", phase)
	}
	// A valid PREPARE ack advances.
	coord.HostAck(res.CutID, "host-a", PhasePrepare)
	phase, _, _ = coord.Status(res.CutID)
	if phase != PhasePause {
		t.Fatalf("expected PhasePause after valid PREPARE ack, got %v", phase)
	}
}

func TestCoordinatorAbortLeavesNoPartialCut(t *testing.T) {
	coord := NewCoordinator()

	var id RequestID
	id[0] = 0xDD

	// Past deadline -> abort before any capture.
	res := coord.Submit(CutRequest{
		ID:       id,
		Op:       CutOpCheckpoint,
		WorldID:  "shop",
		Deadline: time.Now().Add(-time.Second),
	})
	if res.Phase != PhaseAbort {
		t.Fatalf("expected PhaseAbort for past-deadline cut, got %v", res.Phase)
	}
	if res.CutID == "" {
		t.Fatal("expected cut id retained on abort")
	}
	if res.Err == nil {
		t.Fatal("expected abort error")
	}
	// No partial cut: status remains ABORT, no further advancement.
	phase, _, ok := coord.Status(res.CutID)
	if !ok || phase != PhaseAbort {
		t.Fatalf("expected status ABORT, got phase=%v ok=%v", phase, ok)
	}
}
