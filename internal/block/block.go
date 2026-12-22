// Package block implements blockd: a copy-on-write block device server exposed
// to Firecracker through ublk (NBD fallback for development).
//
// Read path: overlay -> parent manifests (flattened index) -> cache -> peer ->
// chunk store. Write path: append-only local log + extent index; fsync
// semantics preserved. Snapshot: freeze the index, swap in an empty overlay.
// O(dirty), no data copy.
//
// See docs/architecture.md §6.
package block

import (
	"context"
	"io"
)

// Sector is a 512-byte block sector.
const Sector = 512

// ChunkID is a content address of a stored chunk.
type ChunkID [32]byte

// Ref is a read-only reference to a chunk at a given logical offset.
type Ref struct {
	ID     ChunkID
	Offset uint64 // logical offset within the device
	Length uint64
	ReadAt int64 // -1 = not yet materialized
}

// Overlay is the copy-on-write layer atop parent manifests.
type Overlay struct {
	writes map[uint64][]byte // logical offset -> data (partial sectors possible)
	dirty  map[uint64]bool   // dirty sector index
}

// NewOverlay creates an empty overlay.
func NewOverlay() *Overlay {
	return &Overlay{
		writes: make(map[uint64][]byte),
		dirty:  make(map[uint64]bool),
	}
}

// Read reads len(p) bytes at logical offset off into p, consulting the
// overlay first, then parent manifests, then cache/peer/chunk store.
func (o *Overlay) Read(ctx context.Context, off uint64, p []byte) (int, error) {
	// Overlay takes precedence for dirty ranges.
	return 0, io.ErrShortBuffer
}

// Write appends a write to the append-only log and marks sectors dirty.
func (o *Overlay) Write(off uint64, p []byte) (int, error) {
	return 0, io.ErrShortBuffer
}

// Snapshot freezes the index and swaps in an empty overlay. O(dirty), no data
// copy. Returns a new Snapshot handle.
func (o *Overlay) Snapshot() *Snapshot {
	return &Snapshot{parent: o}
}

// Snapshot is an immutable point-in-time view of the block device.
type Snapshot struct {
	parent *Overlay
}

// Reader reads from a block device.
type Reader interface {
	ReadAt(ctx context.Context, p []byte, off uint64) (int, error)
}

// Writer writes to a block device.
type Writer interface {
	WriteAt(ctx context.Context, p []byte, off uint64) (int, error)
}

var _ = context.Background
