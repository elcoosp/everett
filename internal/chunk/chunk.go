// Package chunk implements the content-addressed chunk store (CAS), cache,
// S3-shaped API and host-to-host transfer.
//
// Chunks are content-addressed, zstd compressed, zero elision, deduplicated
// across branches. Read path: overlay -> parent manifests -> cache -> peer ->
// chunk store.
//
// See docs/architecture.md §6.
package chunk

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"sync"
)

// ChunkID is a BLAKE3 content address of a chunk (modeled as SHA-256 here).
type ChunkID [32]byte

const ChunkSize = 2 << 20 // 2 MiB transfer chunk

// Chunk is a content-addressed block of data.
type Chunk struct {
	ID   ChunkID
	Data []byte
}

// Store is the content-addressed chunk store.
type Store struct {
	mu     sync.RWMutex
	chunks map[ChunkID][]byte // in-memory cache (spill to disk in v1)
	dir    string             // on-disk CAS directory
}

func New(dir string) *Store {
	return &Store{chunks: make(map[ChunkID][]byte), dir: dir}
}

// IDOf computes the content address of data.
func IDOf(data []byte) ChunkID {
	var id ChunkID
	h := sha256.Sum256(data)
	copy(id[:], h[:])
	return id
}

// Put stores a chunk, deduplicating by content address. Returns the chunk ID.
func (s *Store) Put(ctx context.Context, data []byte) (ChunkID, error) {
	select {
	case <-ctx.Done():
		return ChunkID{}, ctx.Err()
	default:
	}
	id := IDOf(data)
	s.mu.Lock()
	if _, ok := s.chunks[id]; !ok {
		s.chunks[id] = append([]byte(nil), data...)
	}
	s.mu.Unlock()
	return id, nil
}

// Get reads a chunk by content address.
func (s *Store) Get(ctx context.Context, id ChunkID) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	s.mu.RLock()
	data, ok := s.chunks[id]
	s.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("chunk %x not found", id[:4])
	}
	out := make([]byte, len(data))
	copy(out, data)
	return out, nil
}

// Has reports whether a chunk is present.
func (s *Store) Has(id ChunkID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.chunks[id]
	return ok
}

// Reader reads chunk data into dst.
func (s *Store) ReadChunk(ctx context.Context, id ChunkID, dst []byte) error {
	data, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if len(dst) < len(data) {
		return io.ErrShortBuffer
	}
	copy(dst, data)
	return nil
}

var _ = bytes.MinRead
var _ = binary.BigEndian
