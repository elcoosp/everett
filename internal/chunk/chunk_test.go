package chunk

import (
	"context"
	"testing"
)

func TestStoreDedupAndRoundTrip(t *testing.T) {
	s := New("/tmp/everett-chunk-test")
	data1 := []byte("hello world chunk one")
	data2 := []byte("hello world chunk one") // identical -> same id
	id1, err := s.Put(context.Background(), data1)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := s.Put(context.Background(), data2)
	if err != nil {
		t.Fatal(err)
	}
	if id1 != id2 {
		t.Fatal("identical data must dedup to same chunk id")
	}
	got, err := s.Get(context.Background(), id1)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(data1) {
		t.Fatal("round-trip data mismatch")
	}
	if !s.Has(id1) {
		t.Fatal("stored chunk should be present")
	}
	if s.Has(IDOf([]byte("nonexistent"))) {
		t.Fatal("nonexistent chunk should not be present")
	}
}
