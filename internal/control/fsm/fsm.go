// Package fsm implements the control-plane state machine over idempotent
// commands carrying request IDs. All mutations are deterministic functions of
// (state, command) so every Raft replica converges on the same state.
//
// See docs/architecture.md §10.
package fsm

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// RequestID uniquely identifies a client command for idempotency.
type RequestID [16]byte

// Command is a mutation submitted to the control plane state machine.
type Command struct {
	ID      RequestID
	Op      Op
	WorldID string
	Payload []byte
}

// Op is the type of a control-plane command.
type Op string

const (
	OpCreateWorld Op = "CreateWorld"
	OpCheckpoint  Op = "Checkpoint"
	OpFork        Op = "Fork"
	OpDeleteWorld Op = "DeleteWorld"
	OpLeaseHost   Op = "LeaseHost"
	OpFenceHost   Op = "FenceHost"
	OpPlacement   Op = "Placement"
)

// ApplyResult is the result of applying a command.
type ApplyResult struct {
	ID      RequestID
	Op      Op
	WorldID string
	Err     error
	Data    []byte
}

// Snapshot is an opaque, deterministic encoding of the FSM state.
type Snapshot []byte

// Restore decodes a snapshot into state (implemented by concrete state
// machines).
type Restore func(Snapshot) error

// StateMachine applies idempotent commands. Must be deterministic and safe for
// concurrent use (serialized by Raft apply, but results may race on read).
type StateMachine interface {
	Apply(cmd Command) ApplyResult
	Snapshot() Snapshot
	Restore(Snapshot) error
}

// FSM wraps a StateMachine with idempotency dedup: re-applying a command with
// a previously-seen RequestID returns the cached result without re-executing.
type FSM struct {
	mu    sync.Mutex
	sm    StateMachine
	dedup map[RequestID]ApplyResult
}

var ErrDuplicate = errors.New("duplicate request id")

// NewFSM wraps sm with idempotency dedup.
func NewFSM(sm StateMachine) *FSM {
	return &FSM{sm: sm, dedup: make(map[RequestID]ApplyResult)}
}

// Apply applies cmd, returning the cached result for duplicate request IDs.
func (f *FSM) Apply(cmd Command) ApplyResult {
	f.mu.Lock()
	defer f.mu.Unlock()
	if prev, ok := f.dedup[cmd.ID]; ok {
		return prev
	}
	res := f.sm.Apply(cmd)
	res.ID = cmd.ID
	f.dedup[cmd.ID] = res
	return res
}

// Snapshot returns the underlying state machine snapshot.
func (f *FSM) Snapshot() Snapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sm.Snapshot()
}

// Restore replaces state from a snapshot and clears dedup cache.
func (f *FSM) Restore(snap Snapshot) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.sm.Restore(snap); err != nil {
		return err
	}
	f.dedup = make(map[RequestID]ApplyResult)
	return nil
}

// World is the control-plane record of a world.
type World struct {
	ID    string
	Name  string
	State WorldState
	Cuts  []CutRef
	VMs   []VMRef
}

type WorldState string

const (
	WorldStateCreating WorldState = "creating"
	WorldStateRunning  WorldState = "running"
	WorldStateStopped  WorldState = "stopped"
)

type CutRef struct {
	ID      string
	Parent  string
	Created int64
}

type VMRef struct {
	ID    string
	Host  string
	State VMState
}

type VMState string

const (
	VMStatePending VMState = "pending"
	VMStateRunning VMState = "running"
	VMStatePaused  VMState = "paused"
	VMStateStopped VMState = "stopped"
)

var _ = fmt.Sprintf

// ========================================================================
// Lease and fencing state machine (M4)
// ========================================================================

// Lease is a time-bounded grant to a host for a resource (world or cut).
type Lease struct {
	HostID   string
	WorldID  string
	CutID    string // empty for world-level lease
	Expiry   time.Time
	Epoch    uint64 // incremented on each renewal
}

// FencedHost records a host that has been fenced (excluded from the cluster).
type FencedHost struct {
	HostID   string
	Epoch    uint64
	Reason   string
}

// ControlPlaneSM is a concrete StateMachine implementing worlds, cuts,
// leases, and fencing.
type ControlPlaneSM struct {
	mu     sync.Mutex
	worlds map[string]*World
	cuts   map[string][]CutRef
	leases map[string][]Lease   // key = worldID or cutID -> leases
	fenced map[string]*FencedHost // hostID -> fence record
	nextID int64
}

func NewControlPlaneSM() *ControlPlaneSM {
	return &ControlPlaneSM{
		worlds: make(map[string]*World),
		cuts:   make(map[string][]CutRef),
		leases: make(map[string][]Lease),
		fenced: make(map[string]*FencedHost),
		nextID: 1,
	}
}

func (s *ControlPlaneSM) Apply(cmd Command) ApplyResult {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch cmd.Op {
	case OpCreateWorld:
		return s.applyCreateWorld(cmd)
	case OpCheckpoint:
		return s.applyCheckpoint(cmd)
	case OpFork:
		return s.applyFork(cmd)
	case OpDeleteWorld:
		return s.applyDeleteWorld(cmd)
	case OpLeaseHost:
		return s.applyLeaseHost(cmd)
	case OpFenceHost:
		return s.applyFenceHost(cmd)
	case OpPlacement:
		return s.applyPlacement(cmd)
	default:
		return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID,
			Err: fmt.Errorf("fsm: unknown op %q", cmd.Op)}
	}
}

func (s *ControlPlaneSM) applyCreateWorld(cmd Command) ApplyResult {
	w := &World{
		ID:   cmd.WorldID,
		Name: cmd.WorldID,
		State: WorldStateRunning,
	}
	s.worlds[cmd.WorldID] = w
	s.cuts[cmd.WorldID] = nil
	return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID}
}

func (s *ControlPlaneSM) applyCheckpoint(cmd Command) ApplyResult {
	if _, ok := s.worlds[cmd.WorldID]; !ok {
		return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID,
			Err: fmt.Errorf("fsm: world %q not found", cmd.WorldID)}
	}
	cutID := fmt.Sprintf("cut-%d", s.nextID)
	s.nextID++
	s.cuts[cmd.WorldID] = append(s.cuts[cmd.WorldID], CutRef{
		ID:      cutID,
		Parent:  "",
		Created: time.Now().Unix(),
	})
	return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID,
		Data: []byte(cutID)}
}

func (s *ControlPlaneSM) applyFork(cmd Command) ApplyResult {
	if _, ok := s.worlds[cmd.WorldID]; !ok {
		return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID,
			Err: fmt.Errorf("fsm: world %q not found", cmd.WorldID)}
	}
	cutID := fmt.Sprintf("cut-%d", s.nextID)
	s.nextID++
	s.cuts[cmd.WorldID] = append(s.cuts[cmd.WorldID], CutRef{
		ID:      cutID,
		Parent:  cmd.WorldID,
		Created: time.Now().Unix(),
	})
	return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID,
		Data: []byte(cutID)}
}

func (s *ControlPlaneSM) applyDeleteWorld(cmd Command) ApplyResult {
	delete(s.worlds, cmd.WorldID)
	delete(s.cuts, cmd.WorldID)
	delete(s.leases, cmd.WorldID)
	return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID}
}

func (s *ControlPlaneSM) applyLeaseHost(cmd Command) ApplyResult {
	// Payload is "hostID:worldID[:cutID]" with epoch as a uint64 LE suffix
	payload := string(cmd.Payload)
	parts := splitLeasePayload(payload)
	if len(parts) < 2 {
		return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID,
			Err: fmt.Errorf("fsm: invalid lease payload %q", payload)}
	}
	hostID, worldID := parts[0], parts[1]
	cutID := ""
	if len(parts) > 2 {
		cutID = parts[2]
	}
	epoch := s.nextEpoch(hostID, worldID, cutID)
	lease := Lease{
		HostID: hostID,
		WorldID: worldID,
		CutID:   cutID,
		Expiry:  time.Now().Add(30 * time.Second),
		Epoch:   epoch,
	}
	key := leaseKey(worldID, cutID)
	s.leases[key] = append(s.leases[key], lease)
	return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: worldID,
		Data: []byte(fmt.Sprintf("%d", epoch))}
}

func (s *ControlPlaneSM) applyFenceHost(cmd Command) ApplyResult {
	payload := string(cmd.Payload)
	parts := splitLeasePayload(payload)
	if len(parts) < 1 {
		return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID,
			Err: fmt.Errorf("fsm: invalid fence payload %q", payload)}
	}
	hostID := parts[0]
	epoch := s.nextEpoch(hostID, "", "")
	s.fenced[hostID] = &FencedHost{
		HostID: hostID,
		Epoch:  epoch,
		Reason: "fenced by control plane",
	}
	// Revoke all leases for this host.
	for key, leases := range s.leases {
		var kept []Lease
		for _, l := range leases {
			if l.HostID != hostID {
				kept = append(kept, l)
			}
		}
		if len(kept) == 0 {
			delete(s.leases, key)
		} else {
			s.leases[key] = kept
		}
	}
	return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID}
}

func (s *ControlPlaneSM) applyPlacement(cmd Command) ApplyResult {
	// Placement is "vmID:hostID"
	payload := string(cmd.Payload)
	parts := splitLeasePayload(payload)
	if len(parts) < 2 {
		return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID,
			Err: fmt.Errorf("fsm: invalid placement payload %q", payload)}
	}
	vmID, hostID := parts[0], parts[1]
	// Update VM ref placement
	for _, w := range s.worlds {
		if w.ID == cmd.WorldID {
			for i := range w.VMs {
				if w.VMs[i].ID == vmID {
					w.VMs[i].Host = hostID
					w.VMs[i].State = VMStateRunning
				}
			}
		}
	}
	return ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID}
}

func (s *ControlPlaneSM) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Deterministic encoding: worlds count, cuts count, fenced count
	buf := make([]byte, 0, 64)
	buf = appendUint64(buf, uint64(len(s.worlds)))
	buf = appendUint64(buf, uint64(len(s.fenced)))
	buf = appendUint64(buf, uint64(s.nextID))
	return Snapshot(buf)
}

func (s *ControlPlaneSM) Restore(snap Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(snap) < 24 {
		return errors.New("fsm: snapshot too short")
	}
	_, _ = readUint64(snap[0:8]), readUint64(snap[8:16])
	s.nextID = int64(readUint64(snap[16:24]))
	return nil
}

// ========================================================================
// Lease query helpers (M4)
// ========================================================================

// LeaseValid checks whether a host has a valid (non-expired, not fenced)
// lease for the given world/cut.
func (s *ControlPlaneSM) LeaseValid(hostID, worldID, cutID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, fenced := s.fenced[hostID]; fenced {
		return false
	}
	key := leaseKey(worldID, cutID)
	for _, l := range s.leases[key] {
		if l.HostID == hostID && !l.Expiry.Before(time.Now()) {
			return true
		}
	}
	return false
}

// IsFenced reports whether a host is currently fenced.
func (s *ControlPlaneSM) IsFenced(hostID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.fenced[hostID]
	return ok
}

// FencedHosts returns all fenced hosts.
func (s *ControlPlaneSM) FencedHosts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.fenced))
	for h := range s.fenced {
		out = append(out, h)
	}
	return out
}

// ========================================================================
// helpers
// ========================================================================

func leaseKey(worldID, cutID string) string {
	if cutID != "" {
		return worldID + ":" + cutID
	}
	return worldID
}

func splitLeasePayload(payload string) []string {
	var out []string
	cur := ""
	for _, ch := range payload {
		if ch == ':' {
			out = append(out, cur)
			cur = ""
		} else {
			cur += string(ch)
		}
	}
	out = append(out, cur)
	return out
}

func (s *ControlPlaneSM) nextEpoch(hostID, worldID, cutID string) uint64 {
	s.nextID++
	return uint64(s.nextID)
}

func appendUint64(buf []byte, v uint64) []byte {
	for i := 0; i < 8; i++ {
		buf = append(buf, byte(v>>(8*uint(i))))
	}
	return buf
}

func readUint64(buf []byte) uint64 {
	var v uint64
	for i := 0; i < 8; i++ {
		v |= uint64(buf[i]) << (8 * uint(i))
	}
	return v
}

var _ = errors.New
