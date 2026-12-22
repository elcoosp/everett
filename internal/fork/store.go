package fork

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"everett/internal/block"
)

// FileStore is a durable content-addressed chunk store: blobs are written once
// under their sha256 and read back by ID. v1 has no compression/zstd (M3).
type FileStore struct {
	mu    sync.Mutex
	blobs string
}

// NewFileStore creates (or opens) a CAS directory rooted at dir.
func NewFileStore(dir string) (*FileStore, error) {
	blobs := filepath.Join(dir, "blobs")
	if err := os.MkdirAll(blobs, 0o700); err != nil {
		return nil, fmt.Errorf("fork: store mkdir %s: %w", blobs, err)
	}
	return &FileStore{blobs: blobs}, nil
}

// Put stores data under its content address, deduplicating existing blobs.
func (s *FileStore) Put(_ context.Context, data []byte) (block.ChunkID, error) {
	id := sha256.Sum256(data)
	key := hex.EncodeToString(id[:])
	dst := filepath.Join(s.blobs, key)

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := os.Stat(dst); err == nil {
		return id, nil
	} else if !os.IsNotExist(err) {
		return block.ChunkID{}, err
	}
	tmp, err := os.CreateTemp(s.blobs, ".tmp-*")
	if err != nil {
		return block.ChunkID{}, err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }() // no-op after successful rename
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return block.ChunkID{}, err
	}
	if err := tmp.Close(); err != nil {
		return block.ChunkID{}, err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		return block.ChunkID{}, err
	}
	return id, nil
}

// ReadChunk reads id into dst, returning the number of bytes copied.
func (s *FileStore) ReadChunk(_ context.Context, id block.ChunkID, dst []byte) (int, error) {
	src := filepath.Join(s.blobs, hex.EncodeToString(id[:]))
	f, err := os.Open(src)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, block.ErrNotFound
		}
		return 0, err
	}
	defer func() { _ = f.Close() }()
	n, err := io.ReadFull(f, dst)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return n, err
	}
	return n, nil
}

// BuildManifest chunks imagePath into store and returns the cut manifest.
func BuildManifest(ctx context.Context, store *FileStore, imagePath string, chunkSize uint64) (*block.Manifest, error) {
	if chunkSize == 0 {
		return nil, fmt.Errorf("fork: chunk size must be > 0")
	}
	f, err := os.Open(imagePath)
	if err != nil {
		return nil, fmt.Errorf("fork: open image %s: %w", imagePath, err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	logical := uint64(info.Size())
	m := &block.Manifest{LogicalSize: logical, ChunkSize: chunkSize}
	buf := make([]byte, chunkSize)
	var off uint64
	for off < logical {
		n := uint64(len(buf))
		if remaining := logical - off; remaining < n {
			n = remaining
		}
		if _, err := io.ReadFull(f, buf[:n]); err != nil {
			return nil, fmt.Errorf("fork: read image at %d: %w", off, err)
		}
		id, err := store.Put(ctx, buf[:n])
		if err != nil {
			return nil, fmt.Errorf("fork: put chunk at %d: %w", off, err)
		}
		m.Chunks = append(m.Chunks, block.Ref{ID: id, Offset: off, Length: n})
		off += n
	}
	return m, nil
}
