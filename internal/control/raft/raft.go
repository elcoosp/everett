// Package raft wraps etcd-io/raft for the control plane consensus layer.
//
// Three replicas run an embedded KV state machine. Consensus is
// reused; the state machine (internal/control/fsm) is ours. All mutations are
// idempotent commands carrying a request ID.
//
// See docs/architecture.md §10.
package raft

import (
	"context"
	"errors"
	"sync"

	etcdraft "go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
)

// ---- Node interface (public API) ----

// Node is the Raft consensus node interface.
type Node interface {
	Start() error
	Stop() error
	Step(msg Message) error
	Propose(ctx context.Context, command []byte) error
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
	MsgHup MsgType = 1
	MsgBeat MsgType = 2
	MsgPropose MsgType = 3
	MsgAppend MsgType = 4
	MsgAppendResponse MsgType = 5
	MsgRequestVote MsgType = 6
	MsgRequestVoteResponse MsgType = 7
	MsgSnapshot MsgType = 8
	MsgHeartbeat MsgType = 9
	MsgHeartbeatResponse MsgType = 10
	MsgUnreachable MsgType = 11
	MsgTransferLeader MsgType = 12
	MsgTimeoutNow MsgType = 13
	MsgReadIndex MsgType = 14
	MsgReadIndexResponse MsgType = 15
)

// LogEntry is a single entry in the Raft log.
type LogEntry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// Snapshot is an opaque state-machine snapshot.
type Snapshot struct {
	Index   uint64
	Term    uint64
	Data    []byte
	Nodes   []NodeID
	Learners []NodeID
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
	State   string
	Commit  uint64
	Applied uint64
}

// NodeID identifies a control-plane replica.
type NodeID uint64

// Address is a host:port for gRPC mTLS raft communication.
type Address string

// ---- Config ----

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

// node wraps etcd-io/raft's StartNode with our Storage and Transport.
type node struct {
	raft      etcdraft.Node
	storage   Storage
	transport Transport
	id        NodeID
	stopCh    chan struct{}
	mu        sync.Mutex
}

// NewNode creates a Raft node from config (backed by etcd-io/raft).
func NewNode(cfg Config) (Node, error) {
	if cfg.Storage == nil {
		return nil, errors.New("raft: storage is required")
	}
	if cfg.Transport == nil {
		return nil, errors.New("raft: transport is required")
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = 1
	}

	peers := make([]etcdraft.Peer, 0, len(cfg.Peers))
	for _, p := range cfg.Peers {
		peers = append(peers, etcdraft.Peer{ID: uint64(p)})
	}

	es := &etcdStorageAdapter{inner: cfg.Storage}

	cfgEtcd := &etcdraft.Config{
		ID:              uint64(cfg.ID),
		ElectionTick:    cfg.ElectionTick,
		HeartbeatTick:   cfg.HeartbeatTick,
		Storage:         es,
		MaxSizePerMsg:   1024 * 1024,
	}

	rn := etcdraft.StartNode(cfgEtcd, peers)

	n := &node{
		raft:      rn,
		storage:   cfg.Storage,
		transport: cfg.Transport,
		id:        cfg.ID,
		stopCh:    make(chan struct{}),
	}

	go n.run()
	return n, nil
}

func (n *node) run() {
	for {
		select {
		case <-n.stopCh:
			return
		case rd := <-n.raft.Ready():
			n.handleReady(rd)
			n.raft.Advance()
		}
	}
}

func (n *node) handleReady(rd etcdraft.Ready) {
	// Forward messages to peers via transport.
	for _, msg := range rd.Messages {
		m := Message{
			Type:     MsgType(msg.Type),
			From:     NodeID(msg.From),
			To:       NodeID(msg.To),
			Term:     msg.Term,
			LogTerm:  msg.LogTerm,
			Index:    msg.Index,
			Commit:   msg.Commit,
			Context:  msg.Context,
		}
		for _, e := range msg.Entries {
			m.Entries = append(m.Entries, LogEntry{
				Index:   e.Index,
				Term:    e.Term,
				Command: e.Data,
			})
		}
		if len(msg.Snapshot.Data) > 0 {
			m.Snapshot = &Snapshot{
				Index: msg.Snapshot.Metadata.Index,
				Term:  msg.Snapshot.Metadata.Term,
				Data:  msg.Snapshot.Data,
				Nodes: toNodeIDs(msg.Snapshot.Metadata.ConfState.Voters),
				Learners: toNodeIDs(msg.Snapshot.Metadata.ConfState.Learners),
			}
		}
		n.transport.Send(m)
	}
	// Committed entries are applied to the FSM by the caller via Status/Apply.
	_ = rd.CommittedEntries
}

func (n *node) Start() error {
	return nil
}

func (n *node) Stop() error {
	close(n.stopCh)
	n.raft.Stop()
	return nil
}

func (n *node) Step(msg Message) error {
	rm := raftpb.Message{
		Type:      raftpb.MessageType(msg.Type),
		From:      uint64(msg.From),
		To:        uint64(msg.To),
		Term:      msg.Term,
		LogTerm:   msg.LogTerm,
		Index:     msg.Index,
		Commit:    msg.Commit,
		Context:   msg.Context,
	}
	for _, e := range msg.Entries {
		rm.Entries = append(rm.Entries, raftpb.Entry{
			Type:  raftpb.EntryNormal,
			Index: e.Index,
			Term:  e.Term,
			Data:  e.Command,
		})
	}
	if msg.Snapshot != nil {
		rm.Snapshot = raftpb.Snapshot{
			Metadata: raftpb.SnapshotMetadata{
				Index: msg.Snapshot.Index,
				Term:  msg.Snapshot.Term,
				ConfState: raftpb.ConfState{
					Voters:   toUint64s(msg.Snapshot.Nodes...),
					Learners: toUint64s(msg.Snapshot.Learners...),
				},
			},
			Data: msg.Snapshot.Data,
		}
	}
	return n.raft.Step(context.Background(), rm)
}

func (n *node) Propose(ctx context.Context, command []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	return n.raft.Propose(ctx, command)
}

func (n *node) Status() Status {
	st := n.raft.Status()
	ss := st.SoftState
	return Status{
		ID:      NodeID(st.ID),
		Term:    st.HardState.Term,
		Leader:  NodeID(ss.Lead),
		State:   ss.RaftState.String(),
		Commit:  st.HardState.Commit,
		Applied: st.Applied,
	}
}

// ---- etcd storage adapter ----

type etcdStorageAdapter struct {
	inner Storage
}

func (a *etcdStorageAdapter) InitialState() (raftpb.HardState, raftpb.ConfState, error) {
	hs, cs, err := a.inner.InitialState()
	if err != nil {
		return raftpb.HardState{}, raftpb.ConfState{}, err
	}
	return raftpb.HardState{
		Term:   hs.Term,
		Vote:   uint64(hs.Vote),
		Commit: hs.Commit,
	}, raftpb.ConfState{
		Voters:   toUint64s(cs.Nodes...),
		Learners: toUint64s(cs.Learners...),
	}, nil
}

func (a *etcdStorageAdapter) Entries(lo, hi, maxSize uint64) ([]raftpb.Entry, error) {
	ents, err := a.inner.Entries(lo, hi, maxSize)
	if err != nil {
		return nil, err
	}
	out := make([]raftpb.Entry, 0, len(ents))
	for _, e := range ents {
		out = append(out, raftpb.Entry{
			Type:  raftpb.EntryNormal,
			Index: e.Index,
			Term:  e.Term,
			Data:  e.Command,
		})
	}
	return out, nil
}

func (a *etcdStorageAdapter) Term(idx uint64) (uint64, error) {
	return a.inner.Term(idx)
}

func (a *etcdStorageAdapter) LastIndex() (uint64, error) {
	return a.inner.LastIndex()
}

func (a *etcdStorageAdapter) FirstIndex() (uint64, error) {
	return a.inner.FirstIndex()
}

func (a *etcdStorageAdapter) Snapshot() (raftpb.Snapshot, error) {
	snap, err := a.inner.Snapshot()
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	return raftpb.Snapshot{
		Metadata: raftpb.SnapshotMetadata{
			Index: snap.Index,
			Term:  snap.Term,
			ConfState: raftpb.ConfState{
				Voters:   toUint64s(snap.Nodes...),
				Learners: toUint64s(snap.Learners...),
			},
		},
		Data: snap.Data,
	}, nil
}

// ---- in-memory storage ----

type memStorage struct {
	mu      sync.Mutex
	hs      HardState
	cs      ConfState
	entries map[uint64]LogEntry
	last    uint64
	first   uint64
	snap    *Snapshot
}

func newMemStorage() *memStorage {
	return &memStorage{
		entries: make(map[uint64]LogEntry),
		first:   1,
	}
}

func (s *memStorage) InitialState() (HardState, ConfState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs, s.cs, nil
}

func (s *memStorage) SetInitialState(hs HardState, cs ConfState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hs = hs
	s.cs = cs
}

func (s *memStorage) Entries(lo, hi, maxSize uint64) ([]LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lo > s.last {
		return nil, nil
	}
	if hi > s.last+1 {
		hi = s.last + 1
	}
	var out []LogEntry
	for i := lo; i < hi; i++ {
		if e, ok := s.entries[i]; ok {
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *memStorage) Term(idx uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[idx]; ok {
		return e.Term, nil
	}
	if idx == s.first-1 && s.snap != nil {
		return s.snap.Term, nil
	}
	return 0, errors.New("raft: term unavailable")
}

func (s *memStorage) LastIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last, nil
}

func (s *memStorage) FirstIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.first, nil
}

func (s *memStorage) Snapshot() (Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap == nil {
		return Snapshot{}, errors.New("raft: no snapshot")
	}
	return *s.snap, nil
}

func (s *memStorage) append(entries []LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		s.entries[e.Index] = e
		if e.Index > s.last {
			s.last = e.Index
		}
	}
}

func (s *memStorage) compact(first uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.first = first
	for i := uint64(1); i < first; i++ {
		delete(s.entries, i)
	}
}

func (s *memStorage) setSnapshot(snap Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap = &snap
	s.first = snap.Index + 1
}

// ---- helpers ----

func toUint64s(ids ...NodeID) []uint64 {
	out := make([]uint64, 0, len(ids))
	for _, id := range ids {
		out = append(out, uint64(id))
	}
	return out
}

func toNodeIDs(ids []uint64) []NodeID {
	out := make([]NodeID, 0, len(ids))
	for _, id := range ids {
		out = append(out, NodeID(id))
	}
	return out
}
