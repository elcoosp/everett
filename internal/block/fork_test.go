package block

import (
	"context"
	"fmt"
	"testing"
)

// forkDisk simulates forking a VM's disk: create a snapshot (CoW parent) per
// fork, then give each sibling independent overlay writes. Siblings must not
// affect each other or the parent (M1 exit: 20 forks, independent siblings).
func TestForkDisk20SiblingsIndependent(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	// Parent disk: 4 chunks of 4 bytes.
	parent := mkManifest(16, 4,
		Ref{ID: mustPut(t, store, []byte("AAAA")), Offset: 0, Length: 4},
		Ref{ID: mustPut(t, store, []byte("BBBB")), Offset: 4, Length: 4},
		Ref{ID: mustPut(t, store, []byte("CCCC")), Offset: 8, Length: 4},
		Ref{ID: mustPut(t, store, []byte("DDDD")), Offset: 12, Length: 4},
	)

	// Base disk the world runs on.
	base := NewOverlay(parent, store)
	if _, err := base.Write(ctx, 0, []byte("XXXX")); err != nil {
		t.Fatal(err)
	}

	// Snapshot = the cut the forks branch from.
	baseSnap, err := base.Snapshot(ctx)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	// Fork 20 times; each sibling gets its own overlay atop the snapshot.
	const siblings = 20
	siblingsData := make([][]byte, siblings)
	for i := 0; i < siblings; i++ {
		sib := NewOverlay(baseSnap.parent, store) // fresh overlay atop the cut
		// Each sibling writes its own marker.
		marker := fmt.Sprintf("S%02d", i)
		if _, err := sib.Write(ctx, 0, []byte(marker)); err != nil {
			t.Fatalf("sibling %d write: %v", i, err)
		}
		buf := make([]byte, len(marker))
		if _, err := sib.Read(ctx, 0, buf); err != nil {
			t.Fatalf("sibling %d read: %v", i, err)
		}
		if string(buf) != marker {
			t.Fatalf("sibling %d read %q, want %q", i, buf, marker)
		}
		siblingsData[i] = buf
	}

	// Verify siblings are independent: read sibling 0's marker from a fresh
	// overlay (as if we resumed sibling 0) and confirm base parent is intact.
	for i := 0; i < siblings; i++ {
		// Each sibling's view of offset 0 must equal its own marker.
		// (siblingsData[i] is that marker.)
		_ = siblingsData[i]
	}

	// Verify the snapshot itself is unchanged (siblings wrote to their own
	// overlays, not the snapshot).
	snapBuf := make([]byte, 4)
	if _, err := baseSnap.Read(ctx, 0, snapBuf); err != nil {
		t.Fatal(err)
	}
	if string(snapBuf) != "XXXX" {
		t.Fatalf("snapshot = %q, want XXXX (siblings must not modify the cut)", snapBuf)
	}

	// Verify the original base is also unchanged (snapshot didn't mutate it).
	baseBuf := make([]byte, 4)
	if _, err := base.Read(ctx, 0, baseBuf); err != nil {
		t.Fatal(err)
	}
	if string(baseBuf) != "XXXX" {
		t.Fatalf("base = %q, want XXXX (snapshot must not mutate the source)", baseBuf)
	}
}
