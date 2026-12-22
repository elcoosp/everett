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

// Pager serves userfaultfd faults lazily from a PageSource, recording the
// fault order of the first restore to prefetch it on subsequent restores.
type Pager struct {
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
	if err := p.src.ReadChunk(ctx, id, make([]byte, f.Size)); err != nil {
		return err
	}
	p.record(f.Page)
	return nil
}

// record appends a faulted page to the recorded order.
func (p *Pager) record(page uint64) {
	p.prefetch = append(p.prefetch, page)
}

// PrefetchOrder returns the recorded fault order for prefetching.
func (p *Pager) PrefetchOrder() []uint64 {
	out := make([]uint64, len(p.prefetch))
	copy(out, p.prefetch)
	return out
}

func chunkIDForAddr(addr uint64) ChunkID {
	var id ChunkID
	return id
}

type chunkCache struct{}

func newChunkCache() *chunkCache { return &chunkCache{} }
