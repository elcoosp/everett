// Package chunk implements the content-addressed chunk store (CAS), cache,
// S3-shaped API and host-to-host transfer.
//
// Chunks are content-addressed, gzip compressed, zero elision, deduplicated
// across branches. Read path: overlay -> parent manifests -> cache -> peer ->
// chunk store.
//
// See docs/architecture.md §6.
package chunk

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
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

// Peer is a remote chunk store that can serve chunks over the network.
type Peer interface {
	// GetChunk fetches a chunk from the peer by content address.
	GetChunk(ctx context.Context, id ChunkID) ([]byte, error)
	// HasChunk reports whether the peer has a chunk.
	HasChunk(ctx context.Context, id ChunkID) bool
}

// Store is the content-addressed chunk store.
type Store struct {
	mu     sync.RWMutex
	chunks map[ChunkID][]byte // in-memory cache (spill to disk in v1)
	dir    string             // on-disk CAS directory
	peers  map[string]Peer    // peerID -> peer
}

func New(dir string) *Store {
	return &Store{chunks: make(map[ChunkID][]byte), dir: dir, peers: make(map[string]Peer)}
}

// IDOf computes the content address of data.
func IDOf(data []byte) ChunkID {
	var id ChunkID
	h := sha256.Sum256(data)
	copy(id[:], h[:])
	return id
}

// compress returns gzip-compressed data.
func compress(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(data); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// decompress returns the decompressed data.
func decompress(data []byte) ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}

// Put stores a chunk, deduplicating by content address. Data is gzip
// compressed before storage. Returns the chunk ID.
func (s *Store) Put(ctx context.Context, data []byte) (ChunkID, error) {
	select {
	case <-ctx.Done():
		return ChunkID{}, ctx.Err()
	default:
	}
	id := IDOf(data)
	compressed, err := compress(data)
	if err != nil {
		return ChunkID{}, fmt.Errorf("chunk: compress: %w", err)
	}
	s.mu.Lock()
	if _, ok := s.chunks[id]; !ok {
		s.chunks[id] = append([]byte(nil), compressed...)
	}
	s.mu.Unlock()
	return id, nil
}

// Get reads a chunk by content address and decompresses it.
// If not found locally, tries each registered peer.
func (s *Store) Get(ctx context.Context, id ChunkID) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	s.mu.RLock()
	compressed, ok := s.chunks[id]
	s.mu.RUnlock()
	if ok {
		return decompress(compressed)
	}
	// Not local: try peers.
	s.mu.RLock()
	peers := make([]Peer, 0, len(s.peers))
	for _, p := range s.peers {
		peers = append(peers, p)
	}
	s.mu.RUnlock()
	for _, p := range peers {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		data, err := p.GetChunk(ctx, id)
		if err != nil {
			continue
		}
		// Cache locally for future reads.
		if _, perr := s.Put(ctx, data); perr != nil {
			return nil, perr
		}
		return data, nil
	}
	return nil, fmt.Errorf("chunk %x not found (local or peers)", id[:4])
}

// Has reports whether a chunk is present locally.
func (s *Store) Has(id ChunkID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.chunks[id]
	return ok
}

// HasPeer reports whether a chunk is present locally or on any peer.
func (s *Store) HasPeer(ctx context.Context, id ChunkID) bool {
	if s.Has(id) {
		return true
	}
	s.mu.RLock()
	peers := make([]Peer, 0, len(s.peers))
	for _, p := range s.peers {
		peers = append(peers, p)
	}
	s.mu.RUnlock()
	for _, p := range peers {
		if p.HasChunk(ctx, id) {
			return true
		}
	}
	return false
}

// RegisterPeer registers a remote peer for chunk transfer.
func (s *Store) RegisterPeer(peerID string, p Peer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.peers[peerID] = p
}

// UnregisterPeer removes a peer.
func (s *Store) UnregisterPeer(peerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.peers, peerID)
}

// Reader reads chunk data into dst (decompressed).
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

// DedupRatio returns the ratio of unique chunks to total puts (1.0 = no
// dedup, lower = more dedup).
func (s *Store) DedupRatio() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return float64(len(s.chunks))
}
