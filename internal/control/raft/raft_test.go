package raft

import (
	"testing"
)

func TestNewNodeNotImplemented(t *testing.T) {
	// NewNode returns an error until etcd-io/raft is wired (M4).
	cfg := Config{ID: 1, Address: "127.0.0.1:1", Peers: []NodeID{2, 3}}
	_, err := NewNode(cfg)
	if err == nil {
		t.Fatal("expected error when etcd-io/raft not wired")
	}
}

func TestMessageFields(t *testing.T) {
	m := Message{
		Type:    MsgAppend,
		From:    1,
		To:      2,
		Term:    5,
		Index:   10,
		Commit:  8,
		Entries: []LogEntry{{Index: 11, Term: 5, Command: []byte("x")}},
	}
	if m.Type != MsgAppend {
		t.Error("MsgType not set")
	}
	if m.From != 1 || m.To != 2 {
		t.Error("peer ids not set")
	}
	if len(m.Entries) != 1 || m.Entries[0].Index != 11 {
		t.Error("entries not set")
	}
}

func TestStatusFields(t *testing.T) {
	s := Status{ID: 1, Term: 5, Leader: 1, State: "leader", Commit: 10, Applied: 9}
	if s.State != "leader" || s.Leader != 1 || s.Commit != 10 || s.Applied != 9 {
		t.Error("Status fields not set correctly")
	}
}
