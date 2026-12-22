package block

import (
	"context"
	"testing"
)

// memStore is an in-memory ChunkStore for tests.
type memStore struct {
	chunks map[string][]byte
}

func newMemStore() *memStore {
	return &memStore{chunks: make(map[string][]byte)}
}

func (m *memStore) ReadChunk(ctx context.Context, id ChunkID, dst []byte) (int, error) {
	data, ok := m.chunks[string(id[:])]
	if !ok {
		return 0, ErrNotFound
	}
	return copy(dst, data), nil
}

func (m *memStore) Put(ctx context.Context, data []byte) (ChunkID, error) {
	id := ChunkID{}
	// deterministic id from content (for tests only)
	var h ChunkID
	for i, b := range data {
		h[i%32] = h[i%32] + b
	}
	copy(id[:], h[:])
	m.chunks[string(id[:])] = append([]byte(nil), data...)
	return id, nil
}

func mkManifest(logical, chunk uint64, chunks ...Ref) *Manifest {
	return &Manifest{LogicalSize: logical, ChunkSize: chunk, Chunks: chunks}
}

func TestOverlayReadWriteDirty(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	// Parent: 2 chunks of 4 bytes each.
	parent := mkManifest(8, 4,
		Ref{ID: mustPut(t, store, []byte("AAAA")), Offset: 0, Length: 4},
		Ref{ID: mustPut(t, store, []byte("BBBB")), Offset: 4, Length: 4},
	)

	ov := NewOverlay(parent, store)

	// Read parent through overlay.
	buf := make([]byte, 8)
	if _, err := ov.Read(ctx, 0, buf); err != nil {
		t.Fatalf("read parent: %v", err)
	}
	if string(buf) != "AAAABBBB" {
		t.Fatalf("read parent = %q, want AAAABBBB", buf)
	}

	// Write dirty range [4, 8).
	if _, err := ov.Write(ctx, 4, []byte("CCCC")); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf2 := make([]byte, 8)
	if _, err := ov.Read(ctx, 0, buf2); err != nil {
		t.Fatalf("read after write: %v", err)
	}
	if string(buf2) != "AAAACCCC" {
		t.Fatalf("read after write = %q, want AAAACCCC", buf2)
	}
}

func TestSnapshotIsolatesParents(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	parent := mkManifest(8, 4,
		Ref{ID: mustPut(t, store, []byte("AAAA")), Offset: 0, Length: 4},
		Ref{ID: mustPut(t, store, []byte("BBBB")), Offset: 4, Length: 4},
	)

	orig := NewOverlay(parent, store)
	// Dirty a range in the original.
	if _, err := orig.Write(ctx, 0, []byte("ZZZZ")); err != nil {
		t.Fatal(err)
	}

	// Snapshot the original (captures current state including dirty ZZZZ).
	snap, err := orig.Snapshot(ctx)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	// Modify the original AFTER the snapshot; the snapshot must be unaffected.
	if _, err := orig.Write(ctx, 0, []byte("YYYY")); err != nil {
		t.Fatal(err)
	}

	// Snapshot should still show ZZZZ (immutable), original should show YYYY.
	origBuf := make([]byte, 4)
	if _, err := orig.Read(ctx, 0, origBuf); err != nil {
		t.Fatal(err)
	}
	if string(origBuf) != "YYYY" {
		t.Fatalf("original = %q, want YYYY (post-snapshot write)", origBuf)
	}
	snapBuf := make([]byte, 4)
	if _, err := snap.Read(ctx, 0, snapBuf); err != nil {
		t.Fatal(err)
	}
	if string(snapBuf) != "ZZZZ" {
		t.Fatalf("snapshot = %q, want ZZZZ (immutable, unaffected by later orig writes)", snapBuf)
	}
}

func TestSnapshotFlushesDirtyToChunks(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	parent := mkManifest(4, 4, Ref{ID: mustPut(t, store, []byte("AAAA")), Offset: 0, Length: 4})
	ov := NewOverlay(parent, store)
	if _, err := ov.Write(ctx, 0, []byte("CCCC")); err != nil {
		t.Fatal(err)
	}

	snap, err := ov.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Snapshot should show the flushed dirty data CCCC, not the original AAAA.
	buf := make([]byte, 4)
	if _, err := snap.Read(ctx, 0, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "CCCC" {
		t.Fatalf("snapshot = %q, want CCCC (dirty flushed)", buf)
	}
}

func mustPut(t *testing.T, s *memStore, data []byte) ChunkID {
	t.Helper()
	id, err := s.Put(context.Background(), data)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
