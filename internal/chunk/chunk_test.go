package chunk

import (
	"bytes"
	"context"
	"testing"
)

func TestPutGetRoundtrip(t *testing.T) {
	s := New(t.TempDir())
	ctx := context.Background()

	data := bytes.Repeat([]byte("hello world"), 100)
	id, err := s.Put(ctx, data)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := s.Get(ctx, id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Errorf("Get returned different data (got %d bytes, want %d)", len(got), len(data))
	}
}

func TestDedup(t *testing.T) {
	s := New(t.TempDir())
	ctx := context.Background()

	data := []byte("identical content")
	id1, err := s.Put(ctx, data)
	if err != nil {
		t.Fatalf("Put1: %v", err)
	}
	id2, err := s.Put(ctx, data)
	if err != nil {
		t.Fatalf("Put2: %v", err)
	}
	if id1 != id2 {
		t.Error("duplicate content should have the same chunk ID")
	}
	if len(s.chunks) != 1 {
		t.Errorf("store has %d chunks, want 1 (dedup)", len(s.chunks))
	}
}

func TestCompressDeterministic(t *testing.T) {
	// Compression is deterministic for the same input.
	d1 := bytes.Repeat([]byte("A"), 100000)
	d2 := bytes.Repeat([]byte("A"), 100000)
	// Both should produce the same ID.
	id1 := IDOf(d1)
	id2 := IDOf(d2)
	if id1 != id2 {
		t.Error("IDOf should be deterministic")
	}
}

func TestReadChunk(t *testing.T) {
	s := New(t.TempDir())
	ctx := context.Background()

	data := []byte("read me")
	id, _ := s.Put(ctx, data)
	dst := make([]byte, len(data))
	if err := s.ReadChunk(ctx, id, dst); err != nil {
		t.Fatalf("ReadChunk: %v", err)
	}
	if !bytes.Equal(dst, data) {
		t.Error("ReadChunk returned wrong data")
	}
	// Short buffer should error.
	short := make([]byte, len(data)-1)
	if err := s.ReadChunk(ctx, id, short); err == nil {
		t.Error("expected short buffer error")
	}
}

func TestGetMissing(t *testing.T) {
	s := New(t.TempDir())
	ctx := context.Background()
	_, err := s.Get(ctx, ChunkID{1, 2, 3})
	if err == nil {
		t.Error("expected error for missing chunk")
	}
}

func TestHas(t *testing.T) {
	s := New(t.TempDir())
	ctx := context.Background()
	data := []byte("present")
	id, _ := s.Put(ctx, data)
	if !s.Has(id) {
		t.Error("Has should return true after Put")
	}
	if s.Has(ChunkID{0xFF}) {
		t.Error("Has should return false for unknown chunk")
	}
}

func TestDedupRatio(t *testing.T) {
	s := New(t.TempDir())
	ctx := context.Background()
	// Put the same data twice -> 1 unique chunk.
	s.Put(ctx, []byte("same"))
	s.Put(ctx, []byte("same"))
	if got := s.DedupRatio(); got != 1 {
		t.Errorf("DedupRatio = %v, want 1", got)
	}
	// Put different data -> 2 unique chunks.
	s.Put(ctx, []byte("different"))
	if got := s.DedupRatio(); got != 2 {
		t.Errorf("DedupRatio = %v, want 2", got)
	}
}
