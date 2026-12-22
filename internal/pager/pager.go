// Package pager implements the userfaultfd-based lazy memory pager with
// recorded prefetch order and the file-backend mapping path.
//
// Two restore paths, chosen by the scheduler:
//   - File backend: MAP_PRIVATE mapping of the image (clean pages shared
//     through the page cache between siblings on the same host).
//   - userfaultfd pager: lazy faults served from cache, peer, then the chunk
//     store. UFFDIO_COPY creates private pages, so no sharing between siblings.
//
// See docs/architecture.md §5.
package pager

import (
	"context"
	"io"
	"sync"
)

// ChunkID is a content address of a 2 MiB transfer chunk.
type ChunkID [32]byte

// PageSource reads a chunk of memory by content address.
type PageSource interface {
	ReadChunk(ctx context.Context, id ChunkID, dst []byte) error
}

// Fault is a single userfaultfd page fault.
type Fault struct {
	Addr  uint64 // guest virtual address that faulted
	Page  uint64 // page index within the faulting VMA
	Size  uint64 // fault size (4 KiB)
	Write bool   // true for a write fault
}

// chunkCache is a small LRU-ish cache of resolved memory chunks.
type chunkCache struct {
	mu   sync.Mutex
	data map[ChunkID][]byte
}

func newChunkCache() *chunkCache {
	return &chunkCache{data: make(map[ChunkID][]byte)}
}

func (c *chunkCache) get(id ChunkID) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, ok := c.data[id]
	return d, ok
}

func (c *chunkCache) put(id ChunkID, data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[id] = append([]byte(nil), data...)
}

// Pager serves userfaultfd faults lazily from a PageSource, recording the
// fault order of the first restore to prefetch it on subsequent restores.
type Pager struct {
	mu       sync.Mutex
	src      PageSource
	cache    *chunkCache
	prefetch []uint64 // recorded fault order
}

// New creates a pager backed by src.
func New(src PageSource) *Pager {
	return &Pager{src: src, cache: newChunkCache()}
}

// HandleFault serves a single userfaultfd fault, copying the backing chunk
// into dst via UFFDIO_COPY semantics (private pages).
func (p *Pager) HandleFault(ctx context.Context, f Fault, dst io.WriterAt) error {
	id := chunkIDForAddr(f.Addr)

	// Check cache first.
	if data, ok := p.cache.get(id); ok {
		_, err := dst.WriteAt(data, int64(f.Addr))
		p.mu.Lock()
		p.recordLocked(f.Page)
		p.mu.Unlock()
		return err
	}

	// Read from source and cache.
	buf := make([]byte, f.Size)
	if err := p.src.ReadChunk(ctx, id, buf); err != nil {
		return err
	}
	p.cache.put(id, buf)
	_, err := dst.WriteAt(buf, int64(f.Addr))

	p.mu.Lock()
	p.recordLocked(f.Page)
	p.mu.Unlock()
	return err
}

// recordLocked appends a faulted page to the recorded order (caller holds mu).
func (p *Pager) recordLocked(page uint64) {
	p.prefetch = append(p.prefetch, page)
}

// PrefetchOrder returns the recorded fault order for prefetching.
func (p *Pager) PrefetchOrder() []uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]uint64, len(p.prefetch))
	copy(out, p.prefetch)
	return out
}

// ClearPrefetch resets the recorded fault order.
func (p *Pager) ClearPrefetch() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.prefetch = nil
}

// chunkIDForAddr maps a guest virtual address to a 2 MiB content-addressed
// chunk ID. This is a deterministic hash of the address.
func chunkIDForAddr(addr uint64) ChunkID {
	var id ChunkID
	for i := 0; i < 8; i++ {
		id[i] = byte(addr >> (8 * uint(i)))
	}
	return id
}
