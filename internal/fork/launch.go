package fork

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"everett/internal/guestd"
	"everett/internal/vmm"
)

// LaunchConfig configures how a sibling is booted in a VM.
type LaunchConfig struct {
	VCPU        uint32
	MemMB       uint32
	Kernel      string
	BootArgs    string
	RootDevice  string // drive ID for the sibling disk (default "root")
	GuestCID    uint32 // host CID used to reach guestd (Firecracker: 2)
	GuestdPort  uint32
	SocketDir   string
	UDSTemplate string // if set, dial guestd at fmt.Sprintf(template, siblingID)
}

// VMConfig builds the Firecracker config for a sibling: its exported disk as
// the read-write root drive and a vsock device for guestd.
func VMConfig(s *Sibling, cfg LaunchConfig) (vmm.MachineConfig, error) {
	if s == nil {
		return vmm.MachineConfig{}, fmt.Errorf("fork: nil sibling")
	}
	if s.DiskPath == "" {
		return vmm.MachineConfig{}, fmt.Errorf("fork: sibling %s has no disk", s.ID)
	}
	root := cfg.RootDevice
	if root == "" {
		root = "root"
	}
	return vmm.MachineConfig{
		ID:           s.ID,
		VCPUCount:    cfg.VCPU,
		MemSizeMB:    cfg.MemMB,
		BootSource:   vmm.BootSource{KernelImagePath: cfg.Kernel, BootArgs: cfg.BootArgs},
		Drives:       []vmm.Drive{{ID: root, PathOnHost: s.DiskPath, IsReadOnly: false, IsRootDevice: true}},
		VSock:        &vmm.VSockConfig{GuestCID: cfg.GuestCID},
		TraceOptions: nil,
	}, nil
}

type vmMachine interface {
	Init(ctx context.Context) error
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

type fcMachine struct {
	m *vmm.Machine
}

func (f fcMachine) Init(ctx context.Context) error  { return f.m.Init(ctx) }
func (f fcMachine) Start(ctx context.Context) error { return f.m.Start(ctx) }
func (f fcMachine) Stop(ctx context.Context) error  { return f.m.Stop(ctx) }

// VMLauncher launches siblings as Firecracker microVMs with guestd over vsock
// (or a per-sibling UDS). It is testable with a fake vmMachine/dialGuest.
type VMLauncher struct {
	cfg        LaunchConfig
	newMachine func(mc vmm.MachineConfig, socketPath string) vmMachine
	dialGuest  func(ctx context.Context, s *Sibling) (Agent, error)

	mu      sync.Mutex
	handles map[string]vmMachine
}

// NewVMLauncher returns a VMLauncher with default Firecracker and guestd
// dialing (vsock GuestCID:GuestdPort, or UDS when UDSTemplate is set).
func NewVMLauncher(cfg LaunchConfig) *VMLauncher {
	l := &VMLauncher{
		cfg:     cfg,
		handles: map[string]vmMachine{},
	}
	l.newMachine = func(mc vmm.MachineConfig, socketPath string) vmMachine {
		return fcMachine{m: vmm.NewMachine(mc, socketPath)}
	}
	l.dialGuest = l.defaultDial
	return l
}

// Start configures, boots, and connects to guestd for one sibling. On any
// error it stops the VM it started.
func (l *VMLauncher) Start(ctx context.Context, s *Sibling) (Agent, error) {
	mc, err := VMConfig(s, l.cfg)
	if err != nil {
		return nil, err
	}
	sock := filepath.Join(l.cfg.SocketDir, s.ID+".sock")
	m := l.newMachine(mc, sock)

	l.mu.Lock()
	l.handles[s.ID] = m
	l.mu.Unlock()

	fail := func(e error) (Agent, error) {
		l.remove(s.ID)
		_ = m.Stop(ctx)
		return nil, e
	}
	if err := m.Init(ctx); err != nil {
		return fail(fmt.Errorf("fork: init %s: %w", s.ID, err))
	}
	if err := m.Start(ctx); err != nil {
		return fail(fmt.Errorf("fork: start %s: %w", s.ID, err))
	}
	a, err := l.dialGuest(ctx, s)
	if err != nil {
		return fail(fmt.Errorf("fork: guestd %s: %w", s.ID, err))
	}
	return a, nil
}

// Stop stops the VM backing a sibling (no-op if not tracked).
func (l *VMLauncher) Stop(ctx context.Context, s *Sibling) error {
	l.mu.Lock()
	m, ok := l.handles[s.ID]
	delete(l.handles, s.ID)
	l.mu.Unlock()
	if !ok {
		return nil
	}
	if err := m.Stop(ctx); err != nil {
		return fmt.Errorf("fork: stop %s: %w", s.ID, err)
	}
	return nil
}

func (l *VMLauncher) remove(id string) {
	l.mu.Lock()
	delete(l.handles, id)
	l.mu.Unlock()
}

func (l *VMLauncher) defaultDial(ctx context.Context, s *Sibling) (Agent, error) {
	dial := func() (Agent, error) {
		if l.cfg.UDSTemplate != "" {
			c, err := guestd.DialUnix(fmt.Sprintf(l.cfg.UDSTemplate, s.ID))
			if err != nil {
				return nil, err
			}
			return NewGuestdAgent(c), nil
		}
		c, err := guestd.DialVsock(l.cfg.GuestCID, l.cfg.GuestdPort)
		if err != nil {
			return nil, err
		}
		return NewGuestdAgent(c), nil
	}
	for {
		a, err := dial()
		if err == nil {
			return a, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
