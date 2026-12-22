// Package gc implements mark-and-sweep garbage collection with a grace
// period, marking from live Cuts and Branches. Never refcounts across a
// network.
//
// See docs/architecture.md §6.
package gc

import (
	"sync"
	"time"
)

// ChunkID is a content address.
type ChunkID [32]byte

// RefCountSource enumerates live references to chunks.
type RefCountSource interface {
	// LiveChunks returns all chunk IDs referenced by live Cuts and Branches.
	LiveChunks() []ChunkID
}

// Collector performs mark-and-sweep GC. Mark refreshes the current root set;
// Sweep frees chunks that are no longer roots and are past the grace period.
type Collector struct {
	mu     sync.Mutex
	live   map[ChunkID]time.Time // chunk -> last seen as a root
	marked map[ChunkID]struct{}  // current mark cycle roots
	grace  time.Duration
}

func New(grace time.Duration) *Collector {
	return &Collector{
		live:   make(map[ChunkID]time.Time),
		marked: make(map[ChunkID]struct{}),
		grace:  grace,
	}
}

// Mark marks chunks as live from the given source (current root set).
func (c *Collector) Mark(src RefCountSource) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	c.marked = make(map[ChunkID]struct{}, len(src.LiveChunks()))
	for _, id := range src.LiveChunks() {
		c.marked[id] = struct{}{}
		c.live[id] = now
	}
}

// Sweep removes chunks that are no longer roots and are past the grace period.
func (c *Collector) Sweep() []ChunkID {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	var removed []ChunkID
	for id, seen := range c.live {
		if _, stillMarked := c.marked[id]; stillMarked {
			continue // current root: keep
		}
		if now.Sub(seen) <= c.grace {
			continue // within grace: keep
		}
		delete(c.live, id)
		removed = append(removed, id)
	}
	return removed
}

// LiveCount returns the number of live chunks.
func (c *Collector) LiveCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.live)
}
