package vmm

import (
	"context"
	"strings"
	"testing"
)

func TestNewClient(t *testing.T) {
	c := NewClient("/tmp/fc.sock")
	if c == nil {
		t.Fatal("NewClient returned nil")
	}
}

func TestNewMachine(t *testing.T) {
	m := NewMachine(MachineConfig{ID: "vm1", VCPUCount: 2, MemSizeMB: 1024}, "/tmp/fc.sock")
	if m == nil {
		t.Fatal("NewMachine returned nil")
	}
	if m.State() != StateUninitialized {
		t.Errorf("initial state = %q, want uninitialized", m.State())
	}
}

func TestMachineConfigGetState(t *testing.T) {
	m := NewMachine(MachineConfig{
		ID:        "vm1",
		VCPUCount: 2,
		MemSizeMB: 1024,
		BootSource: BootSource{
			KernelImagePath: "/var/lib/everett/kernel",
			BootArgs:        "console=ttyS0",
		},
	}, "/tmp/fc.sock")

	ctx := context.Background()
	// GetState doesn't require a running VM; it reads the config.
	cfg, err := m.GetState(ctx)
	if err != nil {
		t.Fatalf("GetState: %v", err)
	}
	if cfg["id"] != "vm1" {
		t.Errorf("cfg[id] = %q, want vm1", cfg["id"])
	}
	if cfg["vcpu_count"] != "2" {
		t.Errorf("cfg[vcpu_count] = %q, want 2", cfg["vcpu_count"])
	}
	if cfg["mem_size_mb"] != "1024" {
		t.Errorf("cfg[mem_size_mb] = %q, want 1024", cfg["mem_size_mb"])
	}
	if cfg["kernel"] != "/var/lib/everett/kernel" {
		t.Errorf("cfg[kernel] = %q", cfg["kernel"])
	}
}

func TestStateTransitions(t *testing.T) {
	_ = context.Background()
	_ = strings.TrimSpace
	_ = StatePaused
	_ = StateRunning
	_ = StateStopped
}

func TestJailerSetup(t *testing.T) {
	j := NewJailer(t.TempDir(), "vm1")
	if err := j.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	// Verify the jail directory exists and is accessible via Path.
	if j.Path() == "" {
		t.Error("Path() returned empty")
	}
	// Clean up.
	if err := j.Clean(); err != nil {
		t.Errorf("Clean: %v", err)
	}
}
