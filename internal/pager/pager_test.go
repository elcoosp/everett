package pager

import (
	"context"
	"errors"
	"sync"
	"testing"
)

// fakeSource is a PageSource that returns data keyed by chunk ID.
type fakeSource struct {
	mu    map[string][]byte
	calls int
}

func newFakeSource() *fakeSource {
	return &fakeSource{mu: map[string][]byte{}}
}

func (f *fakeSource) ReadChunk(ctx context.Context, id ChunkID, dst []byte) error {
	f.calls++
	key := string(id[:])
	data, ok := f.mu[key]
	if !ok {
		return errors.New("chunk not found")
	}
	if len(dst) < len(data) {
		return shortBufferErr{}
	}
	copy(dst, data)
	return nil
}

type shortBufferErr struct{}

func (shortBufferErr) Error() string { return "short buffer" }

// testWriterAt is a simple io.WriterAt for tests.
type testWriterAt struct {
	mu   sync.Mutex
	data []byte
}

func newTestWriterAt() *testWriterAt { return &testWriterAt{} }

func (w *testWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if int(off)+len(p) > len(w.data) {
		// grow as needed
		newData := make([]byte, int(off)+len(p))
		copy(newData, w.data)
		w.data = newData
	}
	copy(w.data[off:], p)
	return len(p), nil
}

func TestHandleFaultCacheAndPrefetch(t *testing.T) {
	src := newFakeSource()
	// Seed the chunk for addr 0x1000.
	id := chunkIDForAddr(0x1000)
	src.mu[string(id[:])] = []byte("page0")

	p := New(src)
	dst := newTestWriterAt()
	f := Fault{Addr: 0x1000, Page: 0, Size: 4096}

	if err := p.HandleFault(context.Background(), f, dst); err != nil {
		t.Fatalf("HandleFault: %v", err)
	}
	if src.calls != 1 {
		t.Errorf("source calls = %d, want 1", src.calls)
	}
	// Prefetch order should record page 0.
	order := p.PrefetchOrder()
	if len(order) != 1 || order[0] != 0 {
		t.Errorf("prefetch = %v, want [0]", order)
	}

	// Second fault for the same addr should hit cache and not call source.
	if err := p.HandleFault(context.Background(), f, dst); err != nil {
		t.Fatalf("HandleFault 2: %v", err)
	}
	if src.calls != 1 {
		t.Errorf("source calls = %d after cache hit, want 1", src.calls)
	}
}

func TestClearPrefetch(t *testing.T) {
	src := newFakeSource()
	// Seed the chunk that p is backed by.
	id := chunkIDForAddr(0x2000)
	src.mu[string(id[:])] = []byte("page1")
	p := New(src)
	f := Fault{Addr: 0x2000, Page: 1, Size: 4096}
	if err := p.HandleFault(context.Background(), f, newTestWriterAt()); err != nil {
		t.Fatalf("HandleFault: %v", err)
	}
	if len(p.PrefetchOrder()) != 1 {
		t.Fatalf("expected 1 prefetch, got %d", len(p.PrefetchOrder()))
	}
	p.ClearPrefetch()
	if len(p.PrefetchOrder()) != 0 {
		t.Errorf("after ClearPrefetch, want 0, got %d", len(p.PrefetchOrder()))
	}
}

func TestHandleFaultSourceError(t *testing.T) {
	p := New(newFakeSource())
	// No chunk seeded -> source should error.
	f := Fault{Addr: 0x3000, Page: 0, Size: 4096}
	err := p.HandleFault(context.Background(), f, newTestWriterAt())
	if err == nil {
		t.Fatal("expected error from missing chunk")
	}
}

func TestChunkIDForAddr(t *testing.T) {
	// Deterministic: same addr -> same ID.
	a := chunkIDForAddr(0x1000)
	b := chunkIDForAddr(0x1000)
	if a != b {
		t.Error("chunkIDForAddr not deterministic")
	}
	// Different addr -> different ID.
	c := chunkIDForAddr(0x2000)
	if a == c {
		t.Error("chunkIDForAddr collision for different addresses")
	}
}
