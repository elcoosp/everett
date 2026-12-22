// Package seal implements sealgw: the world seal that blocks, stubs, replays
// or allowlists egress from branches.
//
// A fork of production-like state must never charge a real card or send a
// real email.
//
// Modes:
//
//	deny   (default) RST / NXDOMAIN, every attempt logged
//	stub   Declarative HTTP and DNS fakes
//	replay Serves responses recorded in the parent
//	allow  Explicit allowlist, flagged in the UI
//
// See docs/architecture.md §8.
package seal

import (
	"context"
	"net"
	"sync"
)

// Mode is the seal mode for a world/branch.
type Mode string

const (
	ModeDeny   Mode = "deny"   // RST/NXDOMAIN, log every attempt
	ModeStub   Mode = "stub"   // declarative HTTP/DNS fakes
	ModeReplay Mode = "replay" // serve responses recorded in parent
	ModeAllow  Mode = "allow"  // explicit allowlist, flagged in UI
)

// Attempt is a logged egress attempt.
type Attempt struct {
	WorldID string
	Proto   string // tcp, udp, dns, http
	Dst     string // host:port or URL
	Allowed bool
	Reason  string
}

// WorldID identifies a world/branch.
type WorldID string

// Rule is an allowlist rule.
type Rule struct {
	Network string // CIDR
	Ports   []uint16
	Hosts   []string
}

// Gateway enforces egress policy for a world.
type Gateway struct {
	mu    sync.Mutex
	world WorldID
	mode  Mode
	rules []Rule
	log   []Attempt
}

// New creates a seal gateway for the world in the given mode.
func New(world WorldID, mode Mode) *Gateway {
	return &Gateway{world: world, mode: mode}
}

// SetMode changes the seal mode.
func (g *Gateway) SetMode(mode Mode) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.mode = mode
}

// Check evaluates an egress attempt. Returns whether it's allowed and logs it.
func (g *Gateway) Check(ctx context.Context, proto, dst string) (bool, error) {
	g.mu.Lock()
	attempt := Attempt{WorldID: string(g.world), Proto: proto, Dst: dst}
	allowed := g.evaluate(dst)
	attempt.Allowed = allowed
	g.log = append(g.log, attempt)
	g.mu.Unlock()
	_ = ctx
	return allowed, nil
}

func (g *Gateway) evaluate(dst string) bool {
	switch g.mode {
	case ModeDeny:
		return false
	case ModeAllow:
		return g.matchesRule(dst)
	case ModeStub:
		return true // declarative fakes always "succeed"
	case ModeReplay:
		return true // serve recorded response
	default:
		return false
	}
}

func (g *Gateway) matchesRule(dst string) bool {
	host, _, err := net.SplitHostPort(dst)
	if err != nil {
		host = dst
	}
	for _, r := range g.rules {
		for _, h := range r.Hosts {
			if host == h {
				return true
			}
		}
	}
	return false
}

// AddRule appends an allowlist rule.
func (g *Gateway) AddRule(r Rule) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.rules = append(g.rules, r)
}

// Log returns a copy of the egress attempt log.
func (g *Gateway) Log() []Attempt {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]Attempt, len(g.log))
	copy(out, g.log)
	return out
}
