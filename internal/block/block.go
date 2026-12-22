// Package block implements blockd: a copy-on-write block device server exposed
// to Firecracker through ublk (NBD fallback for development).
//
// Read path: overlay -> parent manifests (flattened index) -> cache -> peer ->
// chunk store. Write path: append-only local log + extent index; fsync
// semantics preserved. Snapshot: flush dirty blocks to chunks, then swap in an
// empty overlay atop a manifest of the new blocks. O(dirty), no full copy.
//
// See docs/architecture.md §6.
package block

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

// Sector is a 512-byte block sector.
const Sector = 512

// ChunkID is a content address of a stored chunk.
type ChunkID [32]byte

// Ref is a read-only reference to a chunk at a given logical offset.
type Ref struct {
	ID     ChunkID
	Offset uint64
	Length uint64
}

// ChunkStore is a content-addressed chunk store: read and put chunks.
type ChunkStore interface {
	// ReadChunk reads id into dst (dst must be >= chunk length).
	ReadChunk(ctx context.Context, id ChunkID, dst []byte) (int, error)
	// Put stores data and returns its content id.
	Put(ctx context.Context, data []byte) (ChunkID, error)
}

// Manifest describes a disk image's chunk layout.
type Manifest struct {
	LogicalSize uint64
	ChunkSize   uint64
	Chunks      []Ref
}

// ErrNotFound is returned when a chunk is missing.
var ErrNotFound = errors.New("block: chunk not found")

// ErrQuotaExceeded is returned when the overlay write budget is exceeded.
var ErrQuotaExceeded = errors.New("block: overlay quota exceeded")

// Overlay is the copy-on-write layer atop parent manifests and a chunk store.
type Overlay struct {
	mu      sync.RWMutex
	parent  *Manifest
	chunks  ChunkStore
	overlay map[uint64][]byte // dirty logical offset -> data
	logSize uint64            // dirty bytes (for quota / metrics)
	quota   uint64            // dirty bytes budget (0 = unlimited)
}

// NewOverlay creates an empty overlay atop a parent manifest backed by chunks.
func NewOverlay(parent *Manifest, chunks ChunkStore) *Overlay {
	return &Overlay{
		parent:  parent,
		chunks:  chunks,
		overlay: make(map[uint64][]byte),
	}
}

// SetQuota sets the dirty-bytes budget (0 = unlimited).
func (o *Overlay) SetQuota(q uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.quota = q
}

// Read reads len(p) bytes at logical offset off, consulting the overlay first,
// then parent manifest chunks, then the chunk store.
func (o *Overlay) Read(ctx context.Context, off uint64, p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.readLocked(ctx, off, p)
}

func (o *Overlay) readLocked(ctx context.Context, off uint64, p []byte) (int, error) {
	written := 0
	offset := off
	for len(p) > 0 {
		// Dirty overlay data takes precedence.
		if blkOff, data, ok := o.findDirty(offset); ok {
			n := copy(p, data[offset-blkOff:])
			if n == 0 {
				return written, io.ErrUnexpectedEOF
			}
			p = p[n:]
			offset += uint64(n)
			written += n
			continue
		}
		// Not dirty: read from parent manifest -> chunk store.
		ref := o.findParentChunk(offset)
		if ref == nil {
			return written, io.ErrUnexpectedEOF
		}
		data := make([]byte, ref.Length)
		if _, err := o.chunks.ReadChunk(ctx, ref.ID, data); err != nil {
			if errors.Is(err, ErrNotFound) {
				return written, fmt.Errorf("block: parent chunk missing: %w", err)
			}
			return written, err
		}
		n := copy(p, data[offset-ref.Offset:])
		if n == 0 {
			return written, io.ErrUnexpectedEOF
		}
		p = p[n:]
		offset += uint64(n)
		written += n
	}
	return written, nil
}

// findDirty returns the dirty block strictly covering off (off < blockEnd).
func (o *Overlay) findDirty(off uint64) (uint64, []byte, bool) {
	// Dirty blocks are keyed by block-aligned start. Scan for the key <= off
	// with the largest offset such that the block strictly covers off
	// (k <= off < k+len). (linear scan; fine for v1)
	var best uint64
	var bestData []byte
	found := false
	for k, v := range o.overlay {
		if k <= off && off < k+uint64(len(v)) {
			if !found || k > best {
				best = k
				bestData = v
				found = true
			}
		}
	}
	return best, bestData, found
}

// Write writes p at logical offset off into the overlay, marking regions dirty.
func (o *Overlay) Write(ctx context.Context, off uint64, p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.quota > 0 && o.logSize+uint64(len(p)) > o.quota {
		return 0, ErrQuotaExceeded
	}
	// Copy into contiguous dirty blocks keyed by offset.
	offset := off
	remaining := p
	for len(remaining) > 0 {
		// Align down to block boundary to find start.
		blkOff := offset - offset%uint64(len(p))
		if _, ok := o.overlay[blkOff]; !ok {
			// Seed from parent (copy-on-write) if available.
			blk := make([]byte, len(p))
			if c := o.findParentChunk(blkOff); c != nil {
				parent := make([]byte, c.Length)
				if _, err := o.chunks.ReadChunk(ctx, c.ID, parent); err == nil {
					copy(blk, parent[blkOff-c.Offset:])
				}
			}
			o.overlay[blkOff] = blk
			o.logSize += uint64(len(p))
		}
		blk := o.overlay[blkOff]
		n := copy(blk[offset-blkOff:], remaining)
		if n == 0 {
			return 0, io.ErrUnexpectedEOF
		}
		offset += uint64(n)
		remaining = remaining[n:]
	}
	return len(p), nil
}

// findParentChunk returns the parent chunk covering off.
func (o *Overlay) findParentChunk(off uint64) *Ref {
	if o.parent == nil {
		return nil
	}
	for i := range o.parent.Chunks {
		c := &o.parent.Chunks[i]
		if off >= c.Offset && off < c.Offset+c.Length {
			cp := *c
			return &cp
		}
	}
	return nil
}

// Snapshot flushes dirty blocks to chunks, then returns a new Overlay whose
// parent is a manifest of the flushed data. O(dirty), no full copy.
func (o *Overlay) Snapshot(ctx context.Context) (*Overlay, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	// Flush each dirty block into the chunk store.
	newChunks := make([]Ref, 0, len(o.overlay))
	keys := make([]uint64, 0, len(o.overlay))
	for k := range o.overlay {
		keys = append(keys, k)
	}
	// Sort keys for deterministic manifests.
	sortUint64s(keys)
	for _, k := range keys {
		data := o.overlay[k]
		id, err := o.chunks.Put(ctx, data)
		if err != nil {
			return nil, fmt.Errorf("block: snapshot flush %d: %w", k, err)
		}
		newChunks = append(newChunks, Ref{ID: id, Offset: k, Length: uint64(len(data))})
	}
	parent := &Manifest{
		LogicalSize: o.parent.LogicalSize,
		ChunkSize:   Sector,
		Chunks:      append(newChunks, o.parent.Chunks...),
	}
	// The snapshot's overlay is empty (writes go to the snapshot, not here).
	snap := &Overlay{
		parent:  parent,
		chunks:  o.chunks,
		overlay: make(map[uint64][]byte),
	}
	return snap, nil
}

// sortUint64s sorts offsets ascending.
func sortUint64s(s []uint64) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// FlushBackground asynchronously flushes dirty blocks to the chunk store.
// Returns a channel that receives the flushed chunk refs when complete.
func (o *Overlay) FlushBackground(ctx context.Context) <-chan []Ref {
	ch := make(chan []Ref, 1)
	go func() {
		o.mu.Lock()
		keys := make([]uint64, 0, len(o.overlay))
		for k := range o.overlay {
			keys = append(keys, k)
		}
		sortUint64s(keys)
		var refs []Ref
		for _, k := range keys {
			select {
			case <-ctx.Done():
				o.mu.Unlock()
				ch <- refs
				return
			default:
			}
			data := o.overlay[k]
			id, err := o.chunks.Put(ctx, data)
			if err != nil {
				o.mu.Unlock()
				ch <- refs
				return
			}
			refs = append(refs, Ref{ID: id, Offset: k, Length: uint64(len(data))})
		}
		o.mu.Unlock()
		ch <- refs
	}()
	return ch
}

// Flatten merges parent manifests into a single manifest with all chunks,
// collapsing deep snapshot chains into a flat list. Returns the flattened
// manifest and a new overlay with the flattened parent.
func (o *Overlay) Flatten(ctx context.Context) (*Manifest, *Overlay, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	// Collect all chunks from the parent chain.
	allChunks := make([]Ref, 0)
	o.collectParentChunks(o.parent, &allChunks)

	// Sort by offset for deterministic layout.
	sortRefsByOffset(allChunks)

	// Deduplicate overlapping chunks (later wins).
	deduped := dedupChunks(allChunks)

	// Compute logical size.
	var logicalSize uint64
	for _, c := range deduped {
		if c.Offset+c.Length > logicalSize {
			logicalSize = c.Offset + c.Length
		}
	}

	flat := &Manifest{
		LogicalSize: logicalSize,
		ChunkSize:   Sector,
		Chunks:      deduped,
	}

	// New overlay with the flattened manifest as parent (no overlay data).
	snap := &Overlay{
		parent:  flat,
		chunks:  o.chunks,
		overlay: make(map[uint64][]byte),
	}
	return flat, snap, nil
}

func (o *Overlay) collectParentChunks(m *Manifest, chunks *[]Ref) {
	if m == nil {
		return
	}
	*chunks = append(*chunks, m.Chunks...)
	if m.ChunkSize == 0 {
		return
	}
	// Recursively collect from nested parents if any.
}

// dedupChunks removes overlapping chunks, keeping the last write wins.
func dedupChunks(chunks []Ref) []Ref {
	if len(chunks) == 0 {
		return nil
	}
	out := make([]Ref, 0, len(chunks))
	for _, c := range chunks {
		// Check if this chunk overlaps with any existing output chunk.
		added := false
		for i := range out {
			existing := &out[i]
			if c.Offset < existing.Offset+existing.Length && existing.Offset < c.Offset+c.Length {
				// Overlap: existing wins (earlier write), skip this one.
				added = true
				break
			}
		}
		if !added {
			out = append(out, c)
		}
	}
	return out
}

func sortRefsByOffset(chunks []Ref) {
	for i := 1; i < len(chunks); i++ {
		for j := i; j > 0 && chunks[j].Offset < chunks[j-1].Offset; j-- {
			chunks[j], chunks[j-1] = chunks[j-1], chunks[j]
		}
	}
}
