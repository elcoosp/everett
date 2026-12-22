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
