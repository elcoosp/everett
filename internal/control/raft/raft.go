// Package raft wraps etcd-io/raft for the control plane consensus layer.
//
// Three replicas run an embedded KV (Pebble) state machine. Consensus is
// reused; the state machine (internal/control/fsm) is ours. All mutations are
// idempotent commands carrying a request ID.
//
// See docs/architecture.md §10.
package raft

import (
	"context"
	"fmt"
	"sync"
)

// NodeID identifies a control-plane replica.
type NodeID uint64

// Address is a host:port for gRPC mTLS raft communication.
type Address string

// LogEntry is a single entry in the Raft log.
type LogEntry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// Snapshot is an opaque state-machine snapshot.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// HardState is the persistent Raft state (term, vote, commit).
type HardState struct {
	Term   uint64
	Vote   NodeID
	Commit uint64
}

// ConfState is the cluster membership configuration.
type ConfState struct {
	Nodes    []NodeID
	Learners []NodeID
}

// Status reports node status.
type Status struct {
	ID      NodeID
	Term    uint64
	Leader  NodeID
	State   string // "follower", "candidate", "leader"
	Commit  uint64
	Applied uint64
}

// Node is the Raft consensus node interface.
type Node interface {
	// Start begins processing Raft messages.
	Start() error
	// Stop halts the node.
	Stop() error
	// Step feeds an incoming Raft message from a peer.
	Step(msg Message) error
	// Propose submits a command for agreement across the cluster.
	Propose(ctx context.Context, command []byte) error
	// Status returns current node status.
	Status() Status
}

// Message is a Raft message exchanged between peers.
type Message struct {
	Type     MsgType
	From     NodeID
	To       NodeID
	Term     uint64
	LogTerm  uint64
	Index    uint64
	Commit   uint64
	Entries  []LogEntry
	Snapshot *Snapshot
	Context  []byte
}

// MsgType is the kind of a Raft message.
type MsgType uint64

const (
	MsgHup MsgType = iota + 1
	MsgBeat
	MsgPropose
	MsgAppend
	MsgAppendResponse
	MsgRequestVote
	MsgRequestVoteResponse
	MsgSnapshot
	MsgHeartbeat
	MsgHeartbeatResponse
	MsgUnreachable
	MsgTransferLeader
	MsgTimeoutNow
	MsgReadIndex
	MsgReadIndexResponse
)

// Storage is the persistent Raft storage (log + state).
type Storage interface {
	InitialState() (HardState, ConfState, error)
	Entries(lo, hi, maxSize uint64) ([]LogEntry, error)
	Term(idx uint64) (uint64, error)
	LastIndex() (uint64, error)
	FirstIndex() (uint64, error)
	Snapshot() (Snapshot, error)
}

// Transport sends Raft messages to peers.
type Transport interface {
	Send(msg Message) error
}

// Config configures a Raft node.
type Config struct {
	ID            NodeID
	Address       Address
	Peers         []NodeID
	ElectionTick  int
	HeartbeatTick int
	Storage       Storage
	Transport     Transport
	Applied       uint64
}

// NewNode creates a Raft node from config (implementation backed by etcd-io/raft).
func NewNode(cfg Config) (Node, error) {
	return nil, fmt.Errorf("raft: etcd-io/raft not yet wired (M4)")
}

var _ = sync.Mutex{}
