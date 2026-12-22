// Package cut implements the consistent-cut coordinator and participant state
// machines (IDLE -> PREPARE -> PAUSE -> CAPTURE -> COMMIT -> RESUME, with
// ABORT on any failure).
//
// See docs/architecture.md §4 and spec/cut.tla.
package cut

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"time"
)

// Phase is a VM's cut phase.
type Phase string

const (
	PhaseIdle    Phase = "IDLE"
	PhasePrepare Phase = "PREPARE"
	PhasePause   Phase = "PAUSE"
	PhaseCapture Phase = "CAPTURE"
	PhaseCommit  Phase = "COMMIT"
	PhaseResume  Phase = "RESUME"
	PhaseAbort   Phase = "ABORT"
)

// ChunkID is a BLAKE3 content address of a chunk.
type ChunkID [32]byte

// ChunkRef is a single entry in a manifest: either a content chunk or a zero
// run (ZERO).
type ChunkRef struct {
	ID   ChunkID
	Zero bool
	// Offset within the logical object this chunk covers.
	Offset uint64
	// Length of the chunk in logical bytes.
	Length uint64
}

// Manifest describes one disk image's chunk layout.
type Manifest struct {
	LogicalSize uint64
	ChunkSize   uint64
	Chunks      []ChunkRef
}

// VMState is the captured state of one VM.
type VMState struct {
	VMStateBlob   string            // path to the Firecracker vmstate snapshot
	MemManifest   Manifest          // memory chunk manifest
	DiskManifests []Manifest        // one per disk
	Config        map[string]string // Firecracker VM config snapshot
}

// Cut is an immutable, consistent checkpoint of a whole World.
type Cut struct {
	ID        string
	WorldID   string
	Parent    string // empty for the root cut of a world
	VMs       []VMState
	NetState  []byte // serialized network state (connections, switch state)
	CreatedAt time.Time
	Format    string // e.g. "everett/v1"
}

// Hash computes the content hash of a Cut.
func (c Cut) Hash() string {
	h := sha256.New()
	_ = binary.Write(h, binary.LittleEndian, uint64(len(c.WorldID)))
	h.Write([]byte(c.WorldID))
	_ = binary.Write(h, binary.LittleEndian, uint64(len(c.Parent)))
	h.Write([]byte(c.Parent))
	for _, vm := range c.VMs {
		_ = binary.Write(h, binary.LittleEndian, uint64(len(vm.MemManifest.Chunks)))
		for _, ch := range vm.MemManifest.Chunks {
			h.Write(ch.ID[:])
		}
	}
	h.Write(c.NetState)
	return hex.EncodeToString(h.Sum(nil))
}

// World is a set of VMs + private L2 networks + disks + egress policy.
type World struct {
	ID       string
	Name     string
	VMs      []VMConfig
	Networks []NetConfig
	Disks    []DiskConfig
	Egress   EgressPolicy
}

type VMConfig struct {
	ID       string
	VCPU     uint32
	MemMB    uint32
	Kernel   string
	BootArgs string
	Drives   []DriveConfig
	Nics     []NicConfig
}

type DriveConfig struct {
	ID     string
	Image  string // OCI or ext4 image ref
	SizeGB uint64
}

type NicConfig struct {
	ID  string
	MAC string
	IP  string
	Net string
}

type NetConfig struct {
	ID   string
	CIDR string
}

type DiskConfig struct {
	ID   string
	Size uint64
}

// EgressPolicy is the world seal mode.
type EgressPolicy struct {
	Mode string // deny, stub, replay, allow
}

var _ = fmt.Sprintf
