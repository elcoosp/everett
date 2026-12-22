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
	"errors"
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
	mu     sync.Mutex
	world  WorldID
	mode   Mode
	rules  []Rule
	log    []Attempt
	stubs  map[string]string // DNS name -> stubbed IP (stub mode)
	replay map[string][]byte // request key -> recorded response (replay mode)
}

// New creates a seal gateway for the world in the given mode.
func New(world WorldID, mode Mode) *Gateway {
	return &Gateway{
		world:  world,
		mode:   mode,
		stubs:  make(map[string]string),
		replay: make(map[string][]byte),
	}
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
	allowed, reason := g.evaluate(dst)
	attempt.Allowed = allowed
	attempt.Reason = reason
	g.log = append(g.log, attempt)
	g.mu.Unlock()
	_ = ctx
	return allowed, nil
}

func (g *Gateway) evaluate(dst string) (bool, string) {
	switch g.mode {
	case ModeDeny:
		return false, "egress denied by world seal"
	case ModeAllow:
		if g.matchesRule(dst) {
			return true, "allowlist match"
		}
		return false, "not on allowlist"
	case ModeStub:
		return true, "stubbed response"
	case ModeReplay:
		if _, ok := g.replay[dst]; ok {
			return true, "replay hit"
		}
		return true, "replay miss (synthesized)"
	default:
		return false, "unknown seal mode"
	}
}

func (g *Gateway) matchesRule(dst string) bool {
	host, _, err := net.SplitHostPort(dst)
	if err != nil {
		host = dst
	}
	// Host match.
	for _, r := range g.rules {
		for _, h := range r.Hosts {
			if host == h {
				return true
			}
		}
		// CIDR match.
		if r.Network != "" {
			_, cidr, err := net.ParseCIDR(r.Network)
			if err == nil {
				if ip := net.ParseIP(host); ip != nil && cidr.Contains(ip) {
					return true
				}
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

// AddStubDNS adds a declarative DNS fake: name -> stubbed IP.
func (g *Gateway) AddStubDNS(name, ip string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stubs[name] = ip
}

// StubDNS returns the stubbed IP for a name, or empty if none.
func (g *Gateway) StubDNS(name string) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stubs[name]
}

// ResolveDNS resolves a name using the stub table. Returns the stubbed IP and
// true if a stub exists, or empty and false otherwise. Used by the netfabric
// DNS proxy in stub mode.
func (g *Gateway) ResolveDNS(name string) (string, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ip, ok := g.stubs[name]
	return ip, ok
}

// DNSStubCount returns the number of DNS stubs registered.
func (g *Gateway) DNSStubCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.stubs)
}

// RecordHTTP stores a recorded HTTP response for a request key (replay mode).
// Alias for RecordReplay.
func (g *Gateway) RecordHTTP(key string, response []byte) {
	g.RecordReplay(key, response)
}

// ReplayHTTP returns the recorded HTTP response for a request key, or nil if
// none. Alias for ReplayResponse.
func (g *Gateway) ReplayHTTP(key string) ([]byte, bool) {
	return g.ReplayResponse(key)
}

// RecordReplay stores a recorded response for a request key (replay mode).
func (g *Gateway) RecordReplay(key string, response []byte) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.replay[key] = response
}

// ReplayResponse returns the recorded response for a key, or nil if none.
func (g *Gateway) ReplayResponse(key string) ([]byte, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	resp, ok := g.replay[key]
	return resp, ok
}

// Log returns a copy of the egress attempt log.
func (g *Gateway) Log() []Attempt {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]Attempt, len(g.log))
	copy(out, g.log)
	return out
}

var ErrNotAllowed = errors.New("seal: egress not allowed")

// CheckStrict returns an error when egress is not allowed, useful for callers
// that want to fail fast on blocked egress.
func (g *Gateway) CheckStrict(ctx context.Context, proto, dst string) error {
	allowed, err := g.Check(ctx, proto, dst)
	if err != nil {
		return err
	}
	if !allowed {
		return ErrNotAllowed
	}
	return nil
}
