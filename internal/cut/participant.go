package cut

import (
	"fmt"
	"sync"
	"time"
)

// Participant is the host-side state machine for a cut phase. It acks the
// coordinator when it has reached the given phase for the cut.
//
// docs/architecture.md §4, internal/cut/coordinator.go
type Participant struct {
	mu      sync.Mutex
	id      string // host ID
	worldID string
	phase   Phase
	acked   map[string]Phase // cutID -> last acked phase
}

// NewParticipant creates a participant for hostID serving worldID.
func NewParticipant(hostID, worldID string) *Participant {
	return &Participant{
		id:      hostID,
		worldID: worldID,
		phase:   PhaseIdle,
		acked:   make(map[string]Phase),
	}
}

// ID returns the host ID.
func (p *Participant) ID() string { return p.id }

// Phase returns the current phase.
func (p *Participant) Phase() Phase {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.phase
}

// EnterPhase records that this participant has reached phase for cutID and
// returns the phase to ack. It is idempotent per cut.
func (p *Participant) EnterPhase(cutID string, phase Phase) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.acked[cutID] == phase {
		return nil // already acknowledged
	}
	if !p.canEnter(p.phase, phase) {
		return fmt.Errorf("participant %s: cannot enter %s from %s", p.id, phase, p.phase)
	}
	p.phase = phase
	p.acked[cutID] = phase
	return nil
}

// ack returns the phase to report to the coordinator for cutID. It is the
// current phase (idempotent).
func (p *Participant) ack(cutID string) (Phase, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	acked, ok := p.acked[cutID]
	if !ok {
		return PhaseIdle, fmt.Errorf("participant %s: no ack for cut %s", p.id, cutID)
	}
	return acked, nil
}

// canEnter defines legal phase transitions for a single host. It must follow
// the coordinator order and allow abort.
func (p *Participant) canEnter(from, to Phase) bool {
	if from == to {
		return true
	}
	// Legal forward transitions:
	// IDLE -> PREPARE -> PAUSE -> CAPTURE -> COMMIT -> RESUME
	// ABORT can be entered from any pre-COMMIT phase.
	legal := map[Phase]map[Phase]bool{
		PhaseIdle:    {PhasePrepare: true, PhaseAbort: true},
		PhasePrepare: {PhasePause: true, PhaseAbort: true},
		PhasePause:   {PhaseCapture: true, PhaseAbort: true},
		PhaseCapture: {PhaseCommit: true, PhaseAbort: true},
		PhaseCommit:  {PhaseResume: true},
		PhaseResume:  {PhaseIdle: true, PhaseAbort: true},
		PhaseAbort:   {PhaseIdle: true},
	}
	return legal[from][to]
}

var _ = time.Second
