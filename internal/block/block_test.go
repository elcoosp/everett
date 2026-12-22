package block

import (
	"context"
	"testing"
)

type fakeChunkStore struct {
	data map[[32]byte][]byte
}

func newFakeChunkStore() *fakeChunkStore {
	return &fakeChunkStore{data: make(map[[32]byte][]byte)}
}

func (s *fakeChunkStore) ReadChunk(ctx context.Context, id ChunkID, dst []byte) (int, error) {
	data, ok := s.data[id]
	if !ok {
		return 0, ErrNotFound
	}
	n := copy(dst, data)
	return n, nil
}

func (s *fakeChunkStore) Put(ctx context.Context, data []byte) (ChunkID, error) {
	var id ChunkID
	n := copy(id[:], data)
	if n < 32 {
		for i := n; i < 32; i++ {
			id[i] = 0
		}
	}
	s.data[id] = append([]byte(nil), data...)
	return id, nil
}

func TestOverlayReadWrite(t *testing.T) {
	store := newFakeChunkStore()
	parent := &Manifest{
		LogicalSize: 4096,
		ChunkSize:   512,
		Chunks: []Ref{
			{ID: ChunkID{1}, Offset: 0, Length: 512},
			{ID: ChunkID{2}, Offset: 512, Length: 512},
		},
	}
	// Seed parent chunks.
	store.data[ChunkID{1}] = make([]byte, 512)
	store.data[ChunkID{2}] = make([]byte, 512)

	o := NewOverlay(parent, store)
	ctx := context.Background()

	// Read from parent.
	buf := make([]byte, 512)
	n, err := o.Read(ctx, 0, buf)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if n != 512 {
		t.Errorf("Read = %d bytes, want 512", n)
	}

	// Write dirty data.
	data := make([]byte, 512)
	for i := range data {
		data[i] = 0xAA
	}
	n, err = o.Write(ctx, 0, data)
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if n != 512 {
		t.Errorf("Write = %d bytes, want 512", n)
	}

	// Read back dirty data.
	n, err = o.Read(ctx, 0, buf)
	if err != nil {
		t.Fatalf("Read after write: %v", err)
	}
	if n != 512 {
		t.Errorf("Read after write = %d bytes, want 512", n)
	}
	for i := 0; i < 512; i++ {
		if buf[i] != 0xAA {
			t.Errorf("buf[%d] = 0x%02x, want 0xAA", i, buf[i])
			break
		}
	}
}

func TestOverlaySnapshot(t *testing.T) {
	store := newFakeChunkStore()
	parent := &Manifest{
		LogicalSize: 1024,
		ChunkSize:   512,
		Chunks: []Ref{
			{ID: ChunkID{1}, Offset: 0, Length: 512},
		},
	}
	store.data[ChunkID{1}] = make([]byte, 512)

	o := NewOverlay(parent, store)
	ctx := context.Background()

	// Write dirty data.
	data := make([]byte, 512)
	for i := range data {
		data[i] = 0xBB
	}
	if _, err := o.Write(ctx, 512, data); err != nil {
		t.Fatalf("Write: %v", err)
	}

	// Snapshot.
	snap, err := o.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snap.parent == nil {
		t.Error("snapshot parent should not be nil")
	}
	if len(snap.parent.Chunks) != 2 {
		t.Errorf("snapshot parent chunks = %d, want 2", len(snap.parent.Chunks))
	}
}

func TestOverlayQuota(t *testing.T) {
	store := newFakeChunkStore()
	o := NewOverlay(nil, store)
	o.SetQuota(100) // 100 bytes quota

	ctx := context.Background()
	data := make([]byte, 200)
	if _, err := o.Write(ctx, 0, data); err == nil {
		t.Error("expected quota exceeded error")
	}
}

func TestFlushBackground(t *testing.T) {
	store := newFakeChunkStore()
	parent := &Manifest{LogicalSize: 512, ChunkSize: 512}
	o := NewOverlay(parent, store)
	ctx := context.Background()

	data := make([]byte, 512)
	for i := range data {
		data[i] = 0xCC
	}
	if _, err := o.Write(ctx, 0, data); err != nil {
		t.Fatalf("Write: %v", err)
	}

	ch := o.FlushBackground(ctx)
	refs := <-ch
	if len(refs) != 1 {
		t.Errorf("FlushBackground = %d refs, want 1", len(refs))
	}
}

func TestFlatten(t *testing.T) {
	store := newFakeChunkStore()
	parent := &Manifest{
		LogicalSize: 1024,
		ChunkSize:   512,
		Chunks: []Ref{
			{ID: ChunkID{1}, Offset: 0, Length: 512},
			{ID: ChunkID{2}, Offset: 512, Length: 512},
		},
	}
	o := NewOverlay(parent, store)

	flat, snap, err := o.Flatten(context.Background())
	if err != nil {
		t.Fatalf("Flatten: %v", err)
	}
	if flat.LogicalSize != 1024 {
		t.Errorf("flat LogicalSize = %d, want 1024", flat.LogicalSize)
	}
	if len(flat.Chunks) != 2 {
		t.Errorf("flat chunks = %d, want 2", len(flat.Chunks))
	}
	if snap.parent != flat {
		t.Error("snapshot parent should be the flattened manifest")
	}
}

// newMemStore is an in-memory ChunkStore for tests.
func newMemStore() *fakeChunkStore {
	return &fakeChunkStore{data: make(map[[32]byte][]byte)}
}

// mkManifest creates a Manifest with the given logical size, chunk size, and refs.
func mkManifest(logicalSize, chunkSize uint64, chunks ...Ref) *Manifest {
	return &Manifest{
		LogicalSize: logicalSize,
		ChunkSize:   chunkSize,
		Chunks:      chunks,
	}
}

// mustPut puts data into the store and returns the chunk ID, failing the test on error.
func mustPut(t *testing.T, store ChunkStore, data []byte) ChunkID {
	t.Helper()
	id, err := store.Put(context.Background(), data)
	if err != nil {
		t.Fatalf("mustPut: %v", err)
	}
	return id
}

// fakeChunkStore is an in-memory ChunkStore for tests.
