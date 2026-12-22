package fork

import (
	"context"
	"fmt"

	"everett/internal/guestd"
)

// Agent controls one running sibling (guestd over vsock/unix).
type Agent interface {
	Health(ctx context.Context) (guestd.HealthResult, error)
	Exec(ctx context.Context, argv []string, env map[string]string, timeoutMS int64) (guestd.ExecResult, error)
}

type guestdAgent struct {
	c *guestd.Client
}

// NewGuestdAgent adapts a guestd client to Agent.
func NewGuestdAgent(c *guestd.Client) Agent {
	return &guestdAgent{c: c}
}

func (g *guestdAgent) Health(ctx context.Context) (guestd.HealthResult, error) {
	var h guestd.HealthResult
	if err := g.c.Health(ctx, &h); err != nil {
		return guestd.HealthResult{}, err
	}
	return h, nil
}

func (g *guestdAgent) Exec(ctx context.Context, argv []string, env map[string]string, timeoutMS int64) (guestd.ExecResult, error) {
	var r guestd.ExecResult
	if err := g.c.Exec(ctx, argv, env, timeoutMS, &r); err != nil {
		return guestd.ExecResult{}, err
	}
	return r, nil
}

// Launcher starts and stops one sibling (e.g. a Firecracker VM with guestd on
// vsock). Start must return an Agent bound to that sibling.
type Launcher interface {
	Start(ctx context.Context, s *Sibling) (Agent, error)
	Stop(ctx context.Context, s *Sibling) error
}

// Workload runs against a running sibling.
type Workload interface {
	Run(ctx context.Context, a Agent, s *Sibling) error
}

type WorkloadFunc func(ctx context.Context, a Agent, s *Sibling) error

func (f WorkloadFunc) Run(ctx context.Context, a Agent, s *Sibling) error {
	return f(ctx, a, s)
}

// Running is a sibling that has been started and passed health.
type Running struct {
	Sibling *Sibling
	Agent   Agent
	Health  guestd.HealthResult
}

// Start launches every sibling and checks health. On any error it stops the
// siblings it already started. Successful siblings are left running for the
// caller (which is what lets M1 observe independent continuation).
func Start(ctx context.Context, sibs []*Sibling, l Launcher) ([]Running, error) {
	running := make([]Running, 0, len(sibs))
	stop := func() {
		for _, r := range running {
			_ = l.Stop(ctx, r.Sibling)
		}
	}
	for _, s := range sibs {
		a, err := l.Start(ctx, s)
		if err != nil {
			stop()
			return nil, fmt.Errorf("fork: start %s: %w", s.ID, err)
		}
		h, err := a.Health(ctx)
		if err != nil {
			stop()
			return nil, fmt.Errorf("fork: health %s: %w", s.ID, err)
		}
		if !h.OK {
			stop()
			return nil, fmt.Errorf("fork: health %s not ok", s.ID)
		}
		running = append(running, Running{Sibling: s, Agent: a, Health: h})
	}
	return running, nil
}

// Stop stops all running siblings, returning the first error encountered.
func Stop(ctx context.Context, running []Running, l Launcher) error {
	var first error
	for _, r := range running {
		if err := l.Stop(ctx, r.Sibling); err != nil && first == nil {
			first = fmt.Errorf("fork: stop %s: %w", r.Sibling.ID, err)
		}
	}
	return first
}

// Run starts the siblings, runs the workload on each, and on any error stops
// every sibling it started. On success it leaves them running and returns them.
func Run(ctx context.Context, sibs []*Sibling, l Launcher, w Workload) ([]Running, error) {
	running, err := Start(ctx, sibs, l)
	if err != nil {
		return nil, err
	}
	for _, r := range running {
		if err := w.Run(ctx, r.Agent, r.Sibling); err != nil {
			_ = Stop(ctx, running, l)
			return nil, fmt.Errorf("fork: workload %s: %w", r.Sibling.ID, err)
		}
	}
	return running, nil
}
