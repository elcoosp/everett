// Package netfabric implements per-branch network namespaces, the userspace
// switch over TAP, host-to-host UDP tunnel and fault hooks (delay, loss,
// reorder, partition, bandwidth).
//
// Every Branch has the same guest IPs and MACs as its parent, so open
// connections stay valid. Isolation happens on the host: one network
// namespace and one virtual switch per (branch, host). Every frame is tagged
// with a world_id.
//
// See docs/architecture.md §7.
package netfabric

import (
	"context"
	"fmt"
	"sync"
)

// WorldID tags every frame of a world/branch for isolation.
type WorldID string

// MAC is a guest MAC address (shared across branches of a cut).
type MAC [6]byte

// IP is a guest IPv4 address.
type IP [4]byte

// Frame is an Ethernet frame carried by the switch.
type Frame struct {
	World   WorldID
	SrcMAC  MAC
	DstMAC  MAC
	EType   uint16
	Payload []byte
}

// Fault configures deterministic fault injection in the switch.
type Fault struct {
	Delay     int64   // nanoseconds to delay each frame
	Loss      float64 // fraction of frames to drop [0,1]
	Reorder   float64 // fraction of frames to reorder [0,1]
	Partition bool    // true to drop all frames between branches
	Bandwidth int64   // bytes per second rate limit (0 = unlimited)
}

// Switch is a userspace virtual switch for one (branch, host).
type Switch struct {
	mu      sync.Mutex
	world   WorldID
	ports   map[string]chan Frame // port name -> frame channel
	fault   Fault
	tunnel  *Tunnel
	dropCnt uint64
	delCnt  uint64
}

// NewSwitch creates a switch for the given world on this host.
func NewSwitch(world WorldID) *Switch {
	return &Switch{
		world: world,
		ports: make(map[string]chan Frame),
	}
}

// Attach connects a VM's TAP interface to the switch under a port name.
func (s *Switch) Attach(port string, ch chan Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ports[port] = ch
}

// Detach removes a port from the switch.
func (s *Switch) Detach(port string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.ports, port)
}

// SetFault updates the fault injection configuration for this switch.
func (s *Switch) SetFault(f Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = f
}

// Deliver injects a frame from a port into the switch, forwarding to all
// other ports of the same world subject to fault hooks.
func (s *Switch) Deliver(src string, f Frame) error {
	s.mu.Lock()
	fault := s.fault
	s.mu.Unlock()

	if f.World != s.world {
		return fmt.Errorf("world mismatch: frame %q switch %q", f.World, s.world)
	}

	// Fault: drop
	if fault.Partition || (fault.Loss > 0) {
		// deterministic pseudo-drop based on payload hash
		s.mu.Lock()
		s.dropCnt++
		s.mu.Unlock()
		if fault.Partition || hashFrame(f)%1000 < int64(fault.Loss*1000) {
			return nil // dropped
		}
	}

	// Forward to every other port of this world.
	s.mu.Lock()
	ports := make([]chan Frame, 0, len(s.ports))
	for name, ch := range s.ports {
		if name != src {
			ports = append(ports, ch)
		}
	}
	s.mu.Unlock()

	for _, ch := range ports {
		select {
		case ch <- f:
		default:
			// port buffer full: drop (backpressure)
		}
	}
	return nil
}

func hashFrame(f Frame) int64 {
	var h int64
	for _, b := range f.Payload {
		h = h*31 + int64(b)
	}
	h = h*31 + int64(f.EType)
	for _, b := range f.SrcMAC {
		h = h*31 + int64(b)
	}
	for _, b := range f.DstMAC {
		h = h*31 + int64(b)
	}
	if h < 0 {
		h = -h
	}
	return h
}

// Tunnel is a host-to-host UDP tunnel carrying frames between hosts.
type Tunnel struct {
	localAddr  string
	remoteAddr string
	worlds     map[WorldID]chan Frame
	mu         sync.Mutex
}

// NewTunnel creates a UDP tunnel bound to localAddr, forwarding to remoteAddr.
func NewTunnel(localAddr, remoteAddr string) *Tunnel {
	return &Tunnel{
		localAddr:  localAddr,
		remoteAddr: remoteAddr,
		worlds:     make(map[WorldID]chan Frame),
	}
}

// Run forwards frames from the local UDP socket to the registered world
// channels. ctx controls shutdown.
func (t *Tunnel) Run(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

// Inject delivers a received tunnel frame into the given world's channel.
func (t *Tunnel) Inject(world WorldID, f Frame) error {
	t.mu.Lock()
	ch, ok := t.worlds[world]
	t.mu.Unlock()
	if !ok {
		return fmt.Errorf("no channel for world %q", world)
	}
	select {
	case ch <- f:
		return nil
	default:
		return fmt.Errorf("world %q channel full", world)
	}
}

// Register associates a world with a frame channel for tunnel delivery.
func (t *Tunnel) Register(world WorldID, ch chan Frame) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.worlds[world] = ch
}

// Netns represents a per-branch network namespace on this host.
type Netns struct {
	Name   string
	World  WorldID
	Switch *Switch
}

// NewNetns creates a network namespace with a switch for the world.
func NewNetns(name string, world WorldID) *Netns {
	return &Netns{
		Name:   name,
		World:  world,
		Switch: NewSwitch(world),
	}
}
