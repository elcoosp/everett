package fork

import (
	"context"
	"fmt"
	"testing"

	"everett/internal/vmm"
)

type fakeMachine struct {
	init    int
	start   int
	stop    int
	stopErr error
	lastMC  vmm.MachineConfig
	sock    string
}

func (f *fakeMachine) Init(ctx context.Context) error  { f.init++; return nil }
func (f *fakeMachine) Start(ctx context.Context) error { f.start++; return nil }
func (f *fakeMachine) Stop(ctx context.Context) error {
	f.stop++
	return f.stopErr
}

func TestVMConfig(t *testing.T) {
	s := &Sibling{ID: "sib-000", DiskPath: "/tmp/disk.img"}
	cfg := LaunchConfig{
		VCPU:       2,
		MemMB:      1024,
		Kernel:     "/boot/kernel",
		BootArgs:   "console=ttyS0",
		GuestCID:   2,
		GuestdPort: 1024,
	}
	mc, err := VMConfig(s, cfg)
	if err != nil {
		t.Fatalf("VMConfig: %v", err)
	}
	if mc.ID != "sib-000" {
		t.Errorf("vm id = %q", mc.ID)
	}
	if len(mc.Drives) != 1 {
		t.Fatalf("got %d drives, want 1", len(mc.Drives))
	}
	d := mc.Drives[0]
	if d.PathOnHost != "/tmp/disk.img" || !d.IsRootDevice || d.IsReadOnly {
		t.Errorf("root drive = %+v", d)
	}
	if mc.VSock == nil || mc.VSock.GuestCID != 2 {
		t.Errorf("vsock = %+v", mc.VSock)
	}
	if mc.VCPUCount != 2 || mc.MemSizeMB != 1024 {
		t.Errorf("cpu/mem = %d/%d", mc.VCPUCount, mc.MemSizeMB)
	}
}

func TestVMConfigErrors(t *testing.T) {
	if _, err := VMConfig(nil, LaunchConfig{}); err == nil {
		t.Error("want error for nil sibling")
	}
	if _, err := VMConfig(&Sibling{ID: "x"}, LaunchConfig{}); err == nil {
		t.Error("want error for sibling without disk")
	}
}

func TestVMLauncherStartStop(t *testing.T) {
	ctx := context.Background()
	l := NewVMLauncher(LaunchConfig{
		SocketDir:  t.TempDir(),
		GuestCID:   2,
		GuestdPort: 1024,
		VCPU:       2,
		MemMB:      1024,
		Kernel:     "/boot/kernel",
		BootArgs:   "console=ttyS0",
	})
	fm := &fakeMachine{}
	l.newMachine = func(mc vmm.MachineConfig, socketPath string) vmMachine {
		fm.lastMC = mc
		fm.sock = socketPath
		return fm
	}
	l.dialGuest = func(ctx context.Context, s *Sibling) (Agent, error) {
		return &fakeAgent{id: s.ID, healthy: true}, nil
	}

	s := &Sibling{ID: "sib-000", DiskPath: "/tmp/disk.img"}
	a, err := l.Start(ctx, s)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	fa, ok := a.(*fakeAgent)
	if !ok || fa.id != "sib-000" {
		t.Fatalf("agent not bound to sibling: %#v", a)
	}
	if fm.init != 1 || fm.start != 1 || fm.stop != 0 {
		t.Errorf("machine calls init=%d start=%d stop=%d", fm.init, fm.start, fm.stop)
	}
	if fm.lastMC.ID != "sib-000" || fm.lastMC.Drives[0].PathOnHost != "/tmp/disk.img" {
		t.Errorf("unexpected machine config: %+v", fm.lastMC)
	}
	if fm.sock != l.cfg.SocketDir+"/sib-000.sock" {
		t.Errorf("socket = %q", fm.sock)
	}
	if err := l.Stop(ctx, s); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if fm.stop != 1 {
		t.Errorf("machine stop calls = %d, want 1", fm.stop)
	}
	// Stopping again is a no-op.
	if err := l.Stop(ctx, s); err != nil {
		t.Errorf("second stop: %v", err)
	}
	if fm.stop != 1 {
		t.Errorf("double stop incremented to %d", fm.stop)
	}
}

func TestVMLauncherStopsMachineOnDialFailure(t *testing.T) {
	ctx := context.Background()
	l := NewVMLauncher(LaunchConfig{SocketDir: t.TempDir()})
	fm := &fakeMachine{}
	l.newMachine = func(mc vmm.MachineConfig, socketPath string) vmMachine { return fm }
	l.dialGuest = func(ctx context.Context, s *Sibling) (Agent, error) {
		return nil, fmt.Errorf("guestd unreachable")
	}

	if _, err := l.Start(ctx, &Sibling{ID: "sib-000", DiskPath: "/tmp/d.img"}); err == nil {
		t.Fatal("want error")
	}
	if fm.stop != 1 {
		t.Errorf("machine stop = %d, want 1 (cleanup)", fm.stop)
	}
	// The failed VM is untracked, so Stop is a no-op and does not stop twice.
	if err := l.Stop(ctx, &Sibling{ID: "sib-000", DiskPath: "/tmp/d.img"}); err != nil {
		t.Errorf("stop after failure: %v", err)
	}
	if fm.stop != 1 {
		t.Errorf("double stop after failure: %d", fm.stop)
	}
}
