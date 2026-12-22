// Package fork implements M1 file-backend sibling creation: given a cut disk
// manifest and a chunk store, produce N independent siblings, each with its own
// CoW overlay and its own bootable disk image.
//
// v1 exports a full image per sibling (per the M0 gate: full snapshots to
// tmpfs / small worlds). blockd/qcow2 CoW and dedup are M3. The cut manifest and
// chunk store are never mutated, so siblings cannot affect each other or the
// parent cut.
package fork

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"os"
	"path/filepath"

	"everett/internal/block"
)

// Format is the manifest v1 identifier.
const Format = "everett/v1"

// Chunk is one entry in a sibling manifest (manifest v1 JSON).
type Chunk struct {
	ID     block.ChunkID `json:"id"`
	Offset uint64        `json:"offset"`
	Length uint64        `json:"length"`
}

// Manifest is the on-disk descriptor for one sibling (manifest v1).
type Manifest struct {
	Format      string  `json:"format"`
	Sibling     string  `json:"sibling"`
	Base        string  `json:"base"` // sha256 of the cut manifest
	LogicalSize uint64  `json:"logical_size"`
	ChunkSize   uint64  `json:"chunk_size"`
	Chunks      []Chunk `json:"chunks"`
}

// Sibling is one forked branch: an independent CoW overlay plus its own disk
// image and manifest.
type Sibling struct {
	ID           string
	Dir          string
	DiskPath     string
	ManifestPath string
	Overlay      *block.Overlay
	Manifest     Manifest
}

// Options controls Fork.
type Options struct {
	// Base is the cut disk manifest (immutable).
	Base *block.Manifest
	// Store backs the base chunks and any sibling writes.
	Store block.ChunkStore
	// Count is the number of siblings to create.
	Count int
	// Dir is the root directory for sibling outputs.
	Dir string
	// BaseID labels the cut in sibling IDs (default "cut").
	BaseID string
}

// Fork creates Count independent siblings atop Base. The base manifest and
// store contents are not modified. Each sibling gets:
//   - DiskPath: a full exported image equal to the cut (v1: full copy).
//   - Overlay: a fresh CoW overlay over the cut, for the host/blockd to apply
//     sibling writes without affecting the cut or other siblings.
//   - ManifestPath: manifest v1 JSON describing the disk.
func Fork(ctx context.Context, opts Options) ([]*Sibling, error) {
	if opts.Base == nil {
		return nil, fmt.Errorf("fork: nil base manifest")
	}
	if opts.Count <= 0 {
		return nil, fmt.Errorf("fork: count must be > 0, got %d", opts.Count)
	}
	if opts.Store == nil {
		return nil, fmt.Errorf("fork: nil chunk store")
	}
	baseID := opts.BaseID
	if baseID == "" {
		baseID = "cut"
	}
	if err := os.MkdirAll(opts.Dir, 0o700); err != nil {
		return nil, fmt.Errorf("fork: mkdir %s: %w", opts.Dir, err)
	}

	baseHash := HashManifest(opts.Base)

	siblings := make([]*Sibling, 0, opts.Count)
	for i := 0; i < opts.Count; i++ {
		id := fmt.Sprintf("%s-%03d", baseID, i)
		dir := filepath.Join(opts.Dir, id)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("fork: mkdir %s: %w", dir, err)
		}
		sib := &Sibling{
			ID:           id,
			Dir:          dir,
			DiskPath:     filepath.Join(dir, "disk.img"),
			ManifestPath: filepath.Join(dir, "manifest.json"),
			Overlay:      block.NewOverlay(opts.Base, opts.Store),
		}
		if err := exportOverlay(ctx, sib.Overlay, sib.DiskPath, opts.Base.LogicalSize); err != nil {
			return nil, fmt.Errorf("fork: export %s: %w", id, err)
		}
		sib.Manifest = Manifest{
			Format:      Format,
			Sibling:     id,
			Base:        baseHash,
			LogicalSize: opts.Base.LogicalSize,
			ChunkSize:   opts.Base.ChunkSize,
			Chunks:      toChunks(opts.Base.Chunks),
		}
		b, err := json.MarshalIndent(sib.Manifest, "", "  ")
		if err != nil {
			return nil, fmt.Errorf("fork: marshal manifest %s: %w", id, err)
		}
		if err := os.WriteFile(sib.ManifestPath, b, 0o600); err != nil {
			return nil, fmt.Errorf("fork: write manifest %s: %w", id, err)
		}
		siblings = append(siblings, sib)
	}
	return siblings, nil
}

// exportOverlay writes the full logical view of ov (base + dirty) to path.
func exportOverlay(ctx context.Context, ov *block.Overlay, path string, logicalSize uint64) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	buf := make([]byte, 256*1024)
	var written uint64
	for written < logicalSize {
		n := uint64(len(buf))
		if remaining := logicalSize - written; remaining < n {
			n = remaining
		}
		if _, err := ov.Read(ctx, written, buf[:n]); err != nil {
			return fmt.Errorf("read at %d: %w", written, err)
		}
		if _, err := f.Write(buf[:n]); err != nil {
			return err
		}
		written += n
	}
	return f.Sync()
}

// toChunks converts block refs to the manifest v1 JSON chunk form.
func toChunks(in []block.Ref) []Chunk {
	out := make([]Chunk, len(in))
	for i, r := range in {
		out[i] = Chunk{ID: r.ID, Offset: r.Offset, Length: r.Length}
	}
	return out
}

// HashManifest returns a stable sha256 hex of a manifest.
func HashManifest(m *block.Manifest) string {
	h := sha256.New()
	putU64(h, m.LogicalSize)
	putU64(h, m.ChunkSize)
	for _, r := range m.Chunks {
		putU64(h, r.Offset)
		putU64(h, r.Length)
		h.Write(r.ID[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func putU64(h hash.Hash, v uint64) {
	var b [8]byte
	for i := 0; i < 8; i++ {
		b[i] = byte(v >> (8 * i))
	}
	h.Write(b[:])
}
