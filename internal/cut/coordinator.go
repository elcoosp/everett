// Package cut implements the consistent-cut coordinator and participant state
// machines (IDLE -> PREPARE -> PAUSE -> CAPTURE -> COMMIT -> RESUME, with
// ABORT on any failure).
//
// See docs/architecture.md §4 and spec/cut.tla.
package cut

import (
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

// RequestID is an idempotency key for cut commands.
type RequestID [16]byte

// IDString renders a request ID as a cut id.
func (id RequestID) IDString() string {
	return hex.EncodeToString(id[:])
}

// ----------------------------------------------------------------
// Coordinator state machine (runs on control-plane leader)
// ----------------------------------------------------------------

// CutOp is a cut operation submitted to the coordinator.
type CutOp string

const (
	CutOpCheckpoint CutOp = "Checkpoint"
	CutOpFork       CutOp = "Fork"
)

// CutRequest is an idempotent cut command carrying a request ID.
type CutRequest struct {
	ID       RequestID // request ID for idempotency
	Op       CutOp
	WorldID  string
	Name     string // for Checkpoint
	Count    int    // for Fork
	Parent   string // cut to fork from
	Epoch    uint64
	Deadline time.Time
	// Hosts are the participants that must ack. If empty, all known hosts
	// for the world (or none, stalling the cut) participate.
	Hosts []string
}

// CutResult is the outcome of a cut operation.
type CutResult struct {
	ID     RequestID
	Op     CutOp
	CutID  string
	Err    error
	Phase  Phase
	Branch []string // forked branch IDs
}

// Coordinator drives one cut through the six-phase protocol across all hosts.
type Coordinator struct {
	mu        sync.Mutex
	cuts      map[string]*cutInstance // cutID -> instance
	byWorld   map[string][]string     // worldID -> cutIDs
	nextEpoch uint64
}

type cutInstance struct {
	id       string
	worldID  string
	epoch    uint64
	phase    Phase
	hosts    []string         // host IDs participating
	acks     map[string]Phase // host -> last acked phase
	deadline time.Time
	result   CutResult
	started  time.Time
}

// NewCoordinator creates a cut coordinator.
func NewCoordinator() *Coordinator {
	return &Coordinator{
		cuts:    make(map[string]*cutInstance),
		byWorld: make(map[string][]string),
	}
}

// Submit enqueues a cut request. Returns the cut result (phase will be
// PREPARE or a terminal state). The coordinator does not block waiting for
// host acks; HostAck must be called by the server as host agents ack each
// phase over gRPC.
func (c *Coordinator) Submit(req CutRequest) CutResult {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Idempotency: replay existing result for this request ID.
	for _, inst := range c.cuts {
		if inst.result.ID == req.ID {
			return inst.result
		}
	}

	cutID := req.ID.IDString()
	inst := &cutInstance{
		id:       cutID,
		worldID:  req.WorldID,
		epoch:    req.Epoch,
		phase:    PhaseIdle,
		hosts:    req.Hosts,
		acks:     make(map[string]Phase),
		deadline: req.Deadline,
		started:  time.Now(),
		result:   CutResult{ID: req.ID, Op: req.Op, CutID: cutID},
	}
	c.cuts[cutID] = inst
	c.byWorld[req.WorldID] = append(c.byWorld[req.WorldID], cutID)
	c.nextEpoch++

	// Advance to PREPARE (or terminal if no hosts). Host acks drive further
	// advancement via HostAck.
	c.advanceLocked(inst)

	return inst.result
}

// advance moves the cut instance through phases until it reaches a terminal
// state (COMMIT or ABORT). Caller must hold c.mu.
func (c *Coordinator) advanceLocked(inst *cutInstance) {
	for {
		// Deadline check first: abort if past deadline at any phase,
		// including while waiting for participant acks.
		if !inst.deadline.IsZero() && time.Now().After(inst.deadline) {
			c.abort(inst)
			return
		}

		switch inst.phase {
		case PhaseIdle:
			// PREPARE: each host pre-flushes dirty chunks and checks free space.
			inst.phase = PhasePrepare
			inst.result.Phase = PhasePrepare
		case PhasePrepare:
			if c.allAcked(inst, PhasePrepare) {
				inst.phase = PhasePause
				inst.result.Phase = PhasePause
			} else {
				return // waiting for acks
			}
		case PhasePause:
			if c.allAcked(inst, PhasePause) {
				inst.phase = PhaseCapture
				inst.result.Phase = PhaseCapture
			} else {
				return
			}
		case PhaseCapture:
			if c.allAcked(inst, PhaseCapture) {
				inst.phase = PhaseCommit
				inst.result.Phase = PhaseCommit
				inst.result.CutID = inst.id
			} else {
				return
			}
		case PhaseCommit:
			inst.phase = PhaseResume
			inst.result.Phase = PhaseResume
		case PhaseResume:
			return // terminal
		case PhaseAbort:
			return // terminal
		}
	}
}

// allAcked reports whether every participant host has acked the given phase.
func (c *Coordinator) allAcked(inst *cutInstance, phase Phase) bool {
	if len(inst.hosts) == 0 {
		return false
	}
	for _, h := range inst.hosts {
		if inst.acks[h] != phase {
			return false
		}
	}
	return true
}

// HostAck records a host's ack for a phase and re-advances the protocol.
func (c *Coordinator) HostAck(cutID string, host string, phase Phase) {
	c.mu.Lock()
	defer c.mu.Unlock()
	inst, ok := c.cuts[cutID]
	if !ok || inst.phase != phase {
		return // stale or unknown
	}
	inst.acks[host] = phase
	c.advanceLocked(inst)
}

// Abort triggers an abort for the cut (failure/timeout path).
func (c *Coordinator) Abort(cutID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	inst, ok := c.cuts[cutID]
	if !ok {
		return
	}
	c.abort(inst)
}

func (c *Coordinator) abort(inst *cutInstance) {
	inst.phase = PhaseAbort
	inst.result.Phase = PhaseAbort
	inst.result.Err = fmt.Errorf("cut %s aborted", inst.id)
}

// Status returns the current phase and result for a cut.
func (c *Coordinator) Status(cutID string) (Phase, CutResult, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	inst, ok := c.cuts[cutID]
	if !ok {
		return PhaseIdle, CutResult{}, false
	}
	return inst.phase, inst.result, true
}

// List returns all cuts for a world.
func (c *Coordinator) List(worldID string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.byWorld[worldID]))
	copy(out, c.byWorld[worldID])
	return out
}

var _ = time.Second
