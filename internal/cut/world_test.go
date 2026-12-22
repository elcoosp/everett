package cut

import (
	"testing"
)

func TestCutHashDeterministic(t *testing.T) {
	a := Cut{
		WorldID: "shop",
		VMs: []VMState{
			{MemManifest: Manifest{LogicalSize: 1 << 30, ChunkSize: 2 << 20,
				Chunks: []ChunkRef{{Offset: 0, Length: 2 << 20}}}},
		},
	}
	b := Cut{
		WorldID: "shop",
		VMs: []VMState{
			{MemManifest: Manifest{LogicalSize: 1 << 30, ChunkSize: 2 << 20,
				Chunks: []ChunkRef{{Offset: 0, Length: 2 << 20}}}},
		},
	}
	if a.Hash() != b.Hash() {
		t.Fatal("identical cuts must hash identically")
	}
}

func TestCutHashSensitiveToContent(t *testing.T) {
	a := Cut{WorldID: "shop"}
	b := Cut{WorldID: "other"}
	if a.Hash() == b.Hash() {
		t.Fatal("different cuts must hash differently")
	}
}
