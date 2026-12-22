// Package scheduler implements placement scoring (chunk locality, free RAM,
// anti-affinity, CPU fingerprint) and admission control on worst-case
// divergence.
//
// See docs/architecture.md §10.
package scheduler

import (
	"fmt"
	"sync"
)

// Host describes a KVM host's resources.
type Host struct {
	ID             string
	RAMMB          uint64
	FreeRAM        uint64
	CPUs           uint32
	CPUFingerprint string
}

// World describes placement requirements.
type World struct {
	ID         string
	TotalRAMMB uint64
	VMCount    int
	QuotaMB    uint64 // per-world memory quota (overcommit explicit)
}

// Score ranks a host for placing a world (higher = better).
func Score(host Host, world World) float64 {
	locality := 0.0 // chunk locality (0-1)
	ram := float64(host.FreeRAM) / float64(host.RAMMB)
	anti := 1.0 // anti-affinity (placeholder)
	cpu := 1.0  // CPU fingerprint match (placeholder)
	return 0.4*ram + 0.3*locality + 0.2*anti + 0.1*cpu
}

// Placement is the chosen host for each VM of a world.
type Placement map[string]string // vmID -> hostID

// Scheduler assigns worlds to hosts.
type Scheduler struct {
	mu    sync.Mutex
	hosts map[string]Host
}

func NewScheduler() *Scheduler {
	return &Scheduler{hosts: make(map[string]Host)}
}

func (s *Scheduler) Register(host Host) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hosts[host.ID] = host
}

func (s *Scheduler) Place(world World) (Placement, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	placement := make(Placement)
	var best Host
	var bestScore float64
	found := false
	for _, h := range s.hosts {
		if h.FreeRAM < world.TotalRAMMB {
			continue
		}
		sc := Score(h, world)
		if !found || sc > bestScore {
			best = h
			bestScore = sc
			found = true
		}
	}
	if !found {
		return nil, fmt.Errorf("no host with enough free RAM for world %q", world.ID)
	}
	for i := 0; i < world.VMCount; i++ {
		placement[fmt.Sprintf("%s-vm%d", world.ID, i)] = best.ID
	}
	return placement, nil
}

var _ = fmt.Sprintf
