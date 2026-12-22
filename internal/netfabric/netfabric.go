// Package netfabric implements per-branch network namespaces, the userspace
// switch over TAP, host-to-host UDP tunnel and fault hooks (delay, loss,
// reorder, partition, bandwidth).
//
// Every Branch has the same guest IPs and MACs as its parent, so open
// connections stay valid. Isolation happens on the host: one network
// namespace and one virtual switch per (branch, host). Every frame is tagged
// with a world_id.
//
// Delivery gating: the switch can stop delivering to a VM's TAP (used during
// the cut PAUSE phase) and resume later. Frames sent but not delivered are
// lost on fork, which Ethernet permits and TCP repairs by retransmission.
//
// See docs/architecture.md §7.
package netfabric

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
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

// Fault configures deterministic fault injection in the switch. All faults are
// seeded so they are reproducible across runs.
type Fault struct {
	Delay     time.Duration // per-frame delay
	Loss      float64       // fraction of frames to drop [0,1]
	Reorder   float64       // fraction of frames to reorder [0,1]
	Partition bool          // true to drop all frames between branches
	Bandwidth int64         // bytes per second rate limit (0 = unlimited)
	Seed      int64         // PRNG seed for deterministic faults
}

// Switch is a userspace virtual switch for one (branch, host).
type Switch struct {
	mu     sync.Mutex
	world  WorldID
	ports  map[string]chan Frame // port name -> frame channel
	gated  map[string]bool       // port -> delivery gated (PAUSE)
	fault  Fault
	rng    *rand.Rand
	tunnel *Tunnel

	// Delivery accounting is per destination: Sent == Delivered+Dropped+Gated.
	sent      uint64
	delivered uint64
	dropped   uint64
	gatedCnt  uint64

	// paceMu/tokens/lastPace implement the Bandwidth rate limit (token bucket).
	paceMu   sync.Mutex
	tokens   float64
	lastPace time.Time
}

// NewSwitch creates a switch for the given world on this host.
func NewSwitch(world WorldID) *Switch {
	return &Switch{
		world: world,
		ports: make(map[string]chan Frame),
		gated: make(map[string]bool),
		rng:   rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// NewSeededSwitch creates a switch with a deterministic fault seed.
func NewSeededSwitch(world WorldID, seed int64) *Switch {
	s := NewSwitch(world)
	s.rng = rand.New(rand.NewSource(seed))
	return s
}

// Attach connects a VM's TAP interface to the switch under a port name.
// The channel is buffered; the buffer models the TAP queue depth.
func (s *Switch) Attach(port string, ch chan Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ports[port] = ch
	s.gated[port] = false
}

// Detach removes a port from the switch.
func (s *Switch) Detach(port string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.ports, port)
	delete(s.gated, port)
}

// Gate stops or resumes frame delivery to a port. Used to gate delivery to a
// VM's TAP during the cut PAUSE phase (gated=true) and resume on RESUME
// (gated=false). Gated ports drop delivered frames.
func (s *Switch) Gate(port string, gated bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gated[port] = gated
}

// IsGated reports whether a port's delivery is gated.
func (s *Switch) IsGated(port string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gated[port]
}

// SetFault updates the fault injection configuration for this switch.
func (s *Switch) SetFault(f Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = f
	if f.Seed != 0 {
		s.rng = rand.New(rand.NewSource(f.Seed))
	}
}

// Deliver injects a frame from a port into the switch, forwarding to all
// other ports of the same world subject to gating and fault hooks.
func (s *Switch) Deliver(src string, f Frame) error {
	s.mu.Lock()
	if f.World != s.world {
		s.mu.Unlock()
		return fmt.Errorf("world mismatch: frame %q switch %q", f.World, s.world)
	}
	fault := s.fault
	rng := s.rng
	bw := fault.Bandwidth
	type portCh struct {
		name string
		ch   chan Frame
	}
	ports := make([]portCh, 0, len(s.ports))
	for name, ch := range s.ports {
		if name != src {
			ports = append(ports, portCh{name: name, ch: ch})
		}
	}
	s.mu.Unlock()

	if bw > 0 {
		s.pace(len(f.Payload), bw)
	}
	for _, pc := range ports {
		s.mu.Lock()
		s.sent++
		gated := s.gated[pc.name]
		s.mu.Unlock()
		if gated {
			s.mu.Lock()
			s.gatedCnt++
			s.mu.Unlock()
			continue
		}
		// Fault: drop
		if shouldDrop(fault, rng) {
			s.mu.Lock()
			s.dropped++
			s.mu.Unlock()
			continue
		}
		// Fault: delay
		if fault.Delay > 0 {
			time.Sleep(fault.Delay)
		}
		select {
		case pc.ch <- f:
			s.mu.Lock()
			s.delivered++
			s.mu.Unlock()
		default:
			// port buffer full: drop (backpressure)
			s.mu.Lock()
			s.dropped++
			s.mu.Unlock()
		}
	}
	return nil
}

// pace throttles the source to bw bytes/sec using a token bucket. It sleeps
// only when the bucket cannot cover n bytes, so elapsed time respects the rate.
func (s *Switch) pace(n int, bw int64) {
	s.paceMu.Lock()
	defer s.paceMu.Unlock()
	now := time.Now()
	if s.lastPace.IsZero() {
		s.lastPace = now
		s.tokens = 0
	}
	s.tokens += now.Sub(s.lastPace).Seconds() * float64(bw)
	s.lastPace = now
	need := float64(n)
	if s.tokens >= need {
		s.tokens -= need
		return
	}
	wait := time.Duration((need - s.tokens) / float64(bw) * float64(time.Second))
	time.Sleep(wait)
	s.tokens = 0
	s.lastPace = time.Now()
}

// shouldDrop applies loss/partition/reorder fault hooks deterministically.
func shouldDrop(f Fault, rng *rand.Rand) bool {
	if f.Partition {
		return true
	}
	if f.Loss > 0 && rng.Float64() < f.Loss {
		return true
	}
	if f.Reorder > 0 && rng.Float64() < f.Reorder {
		// Reordering is modeled as a drop-and-later-resend; here we drop to
		// keep the switch stateless. The network recovers via retransmission.
		return true
	}
	return false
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
// channels. ctx controls shutdown. (Socket IO implemented in M4.)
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

// Stats returns switch statistics. Sent is the number of per-destination
// delivery attempts; the invariant Sent == Delivered+Dropped+Gated always
// holds (every attempted destination gets exactly one outcome).
type Stats struct {
	Sent      uint64
	Delivered uint64
	Dropped   uint64
	Gated     uint64
	// Backwards-compatible aliases.
	DropCnt uint64
	DelCnt  uint64
}

// Stats returns current switch stats.
func (s *Switch) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{
		Sent:      s.sent,
		Delivered: s.delivered,
		Dropped:   s.dropped,
		Gated:     s.gatedCnt,
		DropCnt:   s.dropped,
		DelCnt:    s.delivered,
	}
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

var _ = context.Background
