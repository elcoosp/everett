package fork

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"everett/internal/block"
)

type memStore struct {
	m map[string][]byte
}

func newMemStore() *memStore { return &memStore{m: map[string][]byte{}} }

func (s *memStore) Put(_ context.Context, data []byte) (block.ChunkID, error) {
	id := sha256.Sum256(data)
	key := hex.EncodeToString(id[:])
	cp := make([]byte, len(data))
	copy(cp, data)
	s.m[key] = cp
	return id, nil
}

func (s *memStore) ReadChunk(_ context.Context, id block.ChunkID, dst []byte) (int, error) {
	d, ok := s.m[hex.EncodeToString(id[:])]
	if !ok {
		return 0, block.ErrNotFound
	}
	return copy(dst, d), nil
}

func buildBase(t *testing.T, logical, chunk uint64) (*block.Manifest, *memStore, []byte) {
	t.Helper()
	ctx := context.Background()
	store := newMemStore()
	n := logical / chunk
	chunks := make([]block.Ref, 0, n)
	full := make([]byte, logical)
	for i := uint64(0); i < n; i++ {
		off := i * chunk
		buf := full[off : off+chunk]
		// Deterministic per-chunk content: index in the first bytes, zeros after.
		copy(buf, []byte{byte(i), byte(i >> 8), 0xAA, 0x55})
		id, err := store.Put(ctx, buf)
		if err != nil {
			t.Fatalf("put chunk %d: %v", i, err)
		}
		chunks = append(chunks, block.Ref{ID: id, Offset: off, Length: chunk})
	}
	return &block.Manifest{LogicalSize: logical, ChunkSize: chunk, Chunks: chunks}, store, full
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}

// TestFileStoreBuildManifestAndFork covers the file-backed cut: build a
// manifest from a real image (including a partial final chunk), persist chunks
// to disk, fork siblings, and verify their disks equal the image.
func TestFileStoreBuildManifestAndFork(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := NewFileStore(filepath.Join(dir, "store"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	image := make([]byte, 5000) // not a multiple of 512
	for i := range image {
		image[i] = byte(i*7 + 1)
	}
	imgPath := filepath.Join(dir, "base.img")
	if err := os.WriteFile(imgPath, image, 0o600); err != nil {
		t.Fatal(err)
	}

	const chunk = 512
	m, err := BuildManifest(ctx, store, imgPath, chunk)
	if err != nil {
		t.Fatalf("build manifest: %v", err)
	}
	if m.LogicalSize != uint64(len(image)) {
		t.Fatalf("logical size = %d, want %d", m.LogicalSize, len(image))
	}
	if want := uint64((len(image) + chunk - 1) / chunk); uint64(len(m.Chunks)) != want {
		t.Fatalf("got %d chunks, want %d", len(m.Chunks), want)
	}
	for _, r := range m.Chunks {
		got := make([]byte, r.Length)
		if _, err := store.ReadChunk(ctx, r.ID, got); err != nil {
			t.Fatalf("read chunk %d: %v", r.Offset, err)
		}
		if string(got) != string(image[r.Offset:r.Offset+r.Length]) {
			t.Fatalf("chunk at %d mismatch", r.Offset)
		}
	}
	last := m.Chunks[len(m.Chunks)-1]
	if last.Length != uint64(len(image)%chunk) {
		t.Fatalf("last chunk length = %d, want %d", last.Length, len(image)%chunk)
	}

	// Chunks persist: a fresh store over the same directory reads them back.
	store2, err := NewFileStore(filepath.Join(dir, "store"))
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, m.Chunks[0].Length)
	if _, err := store2.ReadChunk(ctx, m.Chunks[0].ID, got); err != nil {
		t.Fatalf("reopened store read: %v", err)
	}
	if string(got) != string(image[:m.Chunks[0].Length]) {
		t.Fatalf("reopened store chunk mismatch")
	}

	// Fork 3 siblings; every disk equals the source image.
	sibs, err := Fork(ctx, Options{Base: m, Store: store, Count: 3, Dir: filepath.Join(dir, "out"), BaseID: "img"})
	if err != nil {
		t.Fatalf("fork: %v", err)
	}
	for _, s := range sibs {
		if b := readFile(t, s.DiskPath); string(b) != string(image) {
			t.Errorf("%s disk != source image", s.ID)
		}
		if s.Manifest.Base != HashManifest(m) {
			t.Errorf("%s manifest base mismatch", s.ID)
		}
	}

	// Invalid inputs fail clearly.
	if _, err := BuildManifest(ctx, store, imgPath, 0); err == nil {
		t.Error("want error for zero chunk size")
	}
	if _, err := BuildManifest(ctx, store, filepath.Join(dir, "missing.img"), chunk); err == nil {
		t.Error("want error for missing image")
	}
}

// TestFork20SiblingsIndependentFiles verifies M1 file-backend siblings: 20
// forks from a cut each get an independent disk image equal to the cut at fork
// time, siblings do not affect each other or the cut, and live CoW writes are
// isolated per sibling. The live-VM counter/TCP e2e is blocked by BUG-0001 /
// the nested-KVM spike; this covers the storage orchestration.
func TestFork20SiblingsIndependentFiles(t *testing.T) {
	const logical, chunk = 4096, 512
	const siblings = 20
	base, store, expected := buildBase(t, logical, chunk)
	ctx := context.Background()

	got, err := Fork(ctx, Options{
		Base:   base,
		Store:  store,
		Count:  siblings,
		Dir:    t.TempDir(),
		BaseID: "cut",
	})
	if err != nil {
		t.Fatalf("fork: %v", err)
	}
	if len(got) != siblings {
		t.Fatalf("got %d siblings, want %d", len(got), siblings)
	}

	// Every disk equals the cut at fork time.
	for _, sib := range got {
		if b := readFile(t, sib.DiskPath); string(b) != string(expected) {
			t.Fatalf("%s disk != cut", sib.ID)
		}
		if sib.Manifest.Format != Format {
			t.Errorf("%s manifest format = %q", sib.ID, sib.Manifest.Format)
		}
		if sib.Manifest.Base != HashManifest(base) {
			t.Errorf("%s manifest base hash mismatch", sib.ID)
		}
		if sib.Manifest.LogicalSize != logical || sib.Manifest.ChunkSize != chunk {
			t.Errorf("%s manifest sizes wrong", sib.ID)
		}
	}

	// Disk files are independent copies: clobber sibling 0's disk, sibling 1
	// must still equal the cut.
	f, err := os.OpenFile(got[0].DiskPath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("X"), 100); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if b := readFile(t, got[1].DiskPath); string(b) != string(expected) {
		t.Fatalf("sibling 1 disk affected by sibling 0 write")
	}

	// Live CoW writes are isolated per sibling and export to divergent images
	// that match the cut everywhere except the sibling's own writes.
	markers := make([][]byte, siblings)
	for i, sib := range got {
		marker := make([]byte, chunk)
		copy(marker, []byte("SIB"))
		copy(marker[3:], []byte{byte(i), byte(i >> 8)})
		markers[i] = marker
		if _, err := sib.Overlay.Write(ctx, 0, marker); err != nil {
			t.Fatalf("%s overlay write: %v", sib.ID, err)
		}
		tmp := filepath.Join(t.TempDir(), "out.img")
		if err := exportOverlay(ctx, sib.Overlay, tmp, logical); err != nil {
			t.Fatalf("%s export: %v", sib.ID, err)
		}
		gotBytes := readFile(t, tmp)
		if string(gotBytes[:chunk]) != string(marker) {
			t.Errorf("%s divergent image first chunk = %q, want marker", sib.ID, gotBytes[:chunk])
		}
		if string(gotBytes[chunk:]) != string(expected[chunk:]) {
			t.Errorf("%s divergent image differs from cut outside sibling writes", sib.ID)
		}
	}

	// Each sibling's overlay holds only its own marker, and the cut is intact.
	for i, sib := range got {
		b := make([]byte, chunk)
		if _, err := sib.Overlay.Read(ctx, 0, b); err != nil {
			t.Fatal(err)
		}
		if string(b) != string(markers[i]) {
			t.Errorf("%s overlay first chunk != its own marker", sib.ID)
		}
	}
	baseView := block.NewOverlay(base, store)
	b2 := make([]byte, chunk)
	if _, err := baseView.Read(ctx, 0, b2); err != nil {
		t.Fatal(err)
	} else if string(b2) != string(expected[:chunk]) {
		t.Fatalf("cut mutated by sibling writes")
	}
}
