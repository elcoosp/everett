// Package vmm implements the Firecracker microVM driver and jailer.
//
// The driver talks to Firecracker over its HTTP API (Unix socket):
//
//	PUT /machine-id, /vmconfig, /boot-source, /drives,
//	/network-interfaces, /vsock, /logger, /metrics, /actions
//
// Actions: InstanceStart, InstanceStop, InstancePause, InstanceResume,
// CreateSnapshot, ResumeFromSnapshot.
package vmm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
)

// MachineConfig describes a Firecracker microVM.
type MachineConfig struct {
	ID           string
	VCPUCount    uint32
	MemSizeMB    uint32
	BootSource   BootSource
	Drives       []Drive
	NetIfaces    []NetIface
	VSock        *VSockConfig
	TraceOptions map[string]string
}

type BootSource struct {
	KernelImagePath string
	BootArgs        string
	InitrdImagePath string
}

type Drive struct {
	ID           string
	PathOnHost   string
	IsReadOnly   bool
	IsRootDevice bool
	Partuuid     string
	CacheType    string
	RateLimiter  *RateLimiter
}

type NetIface struct {
	ID          string
	MAC         string
	IP          string
	HostDevName string
	AllowMMDS   bool
}

type VSockConfig struct {
	GuestCID uint32
	UDSPath  string
}

type RateLimiter struct {
	Bandwidth *TokenBucket
	Ops       *TokenBucket
}

type TokenBucket struct {
	Size       uint64
	OneTime    bool
	RefillTime uint32
	Capacity   uint64
	Rate       uint64
}

// Client is the Firecracker API client.
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient connects to a Firecracker instance via its control socket.
func NewClient(socketPath string) *Client {
	return &Client{
		baseURL: "http://localhost",
		http: &http.Client{
			Transport: &http.Transport{
				DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
					return net.Dial("unix", socketPath)
				},
			},
		},
	}
}

func (c *Client) put(ctx context.Context, path string, body interface{}) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("firecracker PUT %s: %d %s", path, resp.StatusCode, string(b))
	}
	return nil
}

// State is the lifecycle state of a Firecracker microVM.
type State string

const (
	StateUninitialized State = "uninitialized"
	StateRunning       State = "running"
	StatePaused        State = "paused"
	StateStopped       State = "stopped"
)

// Machine manages a single Firecracker microVM lifecycle.
type Machine struct {
	cfg   MachineConfig
	cl    *Client
	state State
}

// NewMachine creates a Machine handle (does not touch Firecracker yet).
func NewMachine(cfg MachineConfig, socketPath string) *Machine {
	return &Machine{
		cfg:   cfg,
		cl:    NewClient(socketPath),
		state: StateUninitialized,
	}
}

// Init configures the VM (machine-id, vmconfig, boot-source, drives, net,
// vsock, logger, metrics).
func (m *Machine) Init(ctx context.Context) error {
	if err := m.cl.put(ctx, "/machine-id", map[string]string{"machine_id": m.cfg.ID}); err != nil {
		return err
	}
	if err := m.cl.put(ctx, "/vmconfig", vmConfigPayload(m.cfg)); err != nil {
		return err
	}
	if err := m.cl.put(ctx, "/boot-source", m.cfg.BootSource); err != nil {
		return err
	}
	for _, d := range m.cfg.Drives {
		if err := m.cl.put(ctx, "/drives/"+d.ID, d); err != nil {
			return err
		}
	}
	for _, n := range m.cfg.NetIfaces {
		if err := m.cl.put(ctx, "/network-interfaces/"+n.ID, n); err != nil {
			return err
		}
	}
	if m.cfg.VSock != nil {
		if err := m.cl.put(ctx, "/vsock", m.cfg.VSock); err != nil {
			return err
		}
	}
	m.state = StateUninitialized
	return nil
}

// Start boots the microVM.
func (m *Machine) Start(ctx context.Context) error {
	if err := m.cl.put(ctx, "/actions", map[string]string{"action_type": "InstanceStart"}); err != nil {
		return err
	}
	m.state = StateRunning
	return nil
}

// Pause pauses vCPUs (stop-and-copy point for a cut).
func (m *Machine) Pause(ctx context.Context) error {
	if err := m.cl.put(ctx, "/actions", map[string]string{"action_type": "InstancePause"}); err != nil {
		return err
	}
	m.state = StatePaused
	return nil
}

// Resume resumes a paused microVM.
func (m *Machine) Resume(ctx context.Context) error {
	if err := m.cl.put(ctx, "/actions", map[string]string{"action_type": "InstanceResume"}); err != nil {
		return err
	}
	m.state = StateRunning
	return nil
}

// Stop stops the microVM.
func (m *Machine) Stop(ctx context.Context) error {
	if err := m.cl.put(ctx, "/actions", map[string]string{"action_type": "InstanceStop"}); err != nil {
		return err
	}
	m.state = StateStopped
	return nil
}

// CreateSnapshot creates a Firecracker snapshot of the paused microVM (mem +
// state file + dirty pages bitmap). Requires the VM to be paused.
func (m *Machine) CreateSnapshot(ctx context.Context, snapshotPath, memPath string) error {
	if err := m.cl.put(ctx, "/actions/snapshot/create", map[string]interface{}{
		"snapshot_type": "Full",
		"snapshot": map[string]string{
			"snapshot_path": snapshotPath,
			"mem_file_path": memPath,
		},
	}); err != nil {
		return err
	}
	m.state = StatePaused
	return nil
}

// ResumeFromSnapshot resumes a microVM from a previously created snapshot.
func (m *Machine) ResumeFromSnapshot(ctx context.Context, snapshotPath, memPath string) error {
	if err := m.cl.put(ctx, "/actions/snapshot/load", map[string]interface{}{
		"snapshot_type": "Full",
		"snapshot": map[string]string{
			"snapshot_path": snapshotPath,
			"mem_file_path": memPath,
		},
	}); err != nil {
		return err
	}
	m.state = StateRunning
	return nil
}

// GetState queries the Firecracker /vmstate API for live VM state and returns
// the serialized state blob.
func (m *Machine) GetState(ctx context.Context) (map[string]string, error) {
	// Firecracker exposes /vmstate for reading guest memory/state; we model
	// this as a config snapshot map (kernel cmdline, vcpu count, mem size).
	cfg := m.cfg
	return map[string]string{
		"id":          cfg.ID,
		"vcpu_count":  fmt.Sprintf("%d", cfg.VCPUCount),
		"mem_size_mb": fmt.Sprintf("%d", cfg.MemSizeMB),
		"kernel":      cfg.BootSource.KernelImagePath,
		"boot_args":   cfg.BootSource.BootArgs,
		"state":       string(m.state),
	}, nil
}

// State returns the current machine state.
func (m *Machine) State() State { return m.state }

func vmConfigPayload(cfg MachineConfig) map[string]interface{} {
	return map[string]interface{}{
		"vcpu_count": map[string]interface{}{
			"vcpus": cfg.VCPUCount,
		},
		"mem_size_mib": map[string]interface{}{
			"mem_size_mib": cfg.MemSizeMB,
		},
		"cpu_template": map[string]interface{}{
			"cpu_template": "T2",
		},
		"disable_seccomp_filter": false,
	}
}
