package gc

import (
	"testing"
	"time"
)

type fakeSource struct {
	chunks []ChunkID
}

func (f *fakeSource) LiveChunks() []ChunkID { return f.chunks }

func TestMarkAndSweepGracePeriod(t *testing.T) {
	c := New(0) // zero grace: sweep immediately removes unmarked
	src := &fakeSource{chunks: []ChunkID{{1}, {2}, {3}}}
	c.Mark(src)
	if c.LiveCount() != 3 {
		t.Fatalf("expected 3 live chunks, got %d", c.LiveCount())
	}
	// Mark again with only {1},{2}; {3} should be swept.
	src.chunks = []ChunkID{{1}, {2}}
	c.Mark(src)
	removed := c.Sweep()
	if len(removed) != 1 {
		t.Fatalf("expected 1 removed, got %d", len(removed))
	}
	if c.LiveCount() != 2 {
		t.Fatalf("expected 2 live after sweep, got %d", c.LiveCount())
	}
}

func TestGracePeriodKeepsRecentlySeen(t *testing.T) {
	c := New(time.Hour) // long grace: nothing swept soon
	src := &fakeSource{chunks: []ChunkID{{1}, {2}}}
	c.Mark(src)
	src.chunks = []ChunkID{{1}} // {2} no longer live
	c.Mark(src)
	removed := c.Sweep()
	if len(removed) != 0 {
		t.Fatalf("expected 0 removed within grace, got %d", len(removed))
	}
}
