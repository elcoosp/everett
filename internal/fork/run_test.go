package fork

import (
	"context"
	"fmt"
	"testing"

	"everett/internal/guestd"
)

type fakeAgent struct {
	id      string
	count   int
	healthy bool
	stopped bool
}

func (a *fakeAgent) Health(ctx context.Context) (guestd.HealthResult, error) {
	if !a.healthy {
		return guestd.HealthResult{OK: false}, fmt.Errorf("unhealthy")
	}
	return guestd.HealthResult{OK: true, PID: uint32(len(a.id)), UptimeNS: 1}, nil
}

func (a *fakeAgent) Exec(ctx context.Context, argv []string, env map[string]string, timeoutMS int64) (guestd.ExecResult, error) {
	switch argv[0] {
	case "bump":
		a.count++
		return guestd.ExecResult{ExitCode: 0, Stdout: fmt.Sprintf("%d", a.count)}, nil
	case "ping":
		return guestd.ExecResult{ExitCode: 0, Stdout: "pong"}, nil
	}
	return guestd.ExecResult{ExitCode: 1, Stderr: "unknown"}, fmt.Errorf("unknown command %q", argv[0])
}

type fakeLauncher struct {
	agents  map[string]*fakeAgent
	stopped map[string]bool
	startFn func(ctx context.Context, s *Sibling) (Agent, error)
}

func newFakeLauncher() *fakeLauncher {
	l := &fakeLauncher{agents: map[string]*fakeAgent{}, stopped: map[string]bool{}}
	l.startFn = l.defaultStart
	return l
}

func (l *fakeLauncher) defaultStart(ctx context.Context, s *Sibling) (Agent, error) {
	a := &fakeAgent{id: s.ID, healthy: true}
	l.agents[s.ID] = a
	return a, nil
}

func (l *fakeLauncher) Start(ctx context.Context, s *Sibling) (Agent, error) {
	return l.startFn(ctx, s)
}

func (l *fakeLauncher) Stop(ctx context.Context, s *Sibling) error {
	l.stopped[s.ID] = true
	return nil
}

func TestRunIsolatesSiblings(t *testing.T) {
	ctx := context.Background()
	sibs := []*Sibling{{ID: "sib-000"}, {ID: "sib-001"}, {ID: "sib-002"}}
	l := newFakeLauncher()

	w := WorkloadFunc(func(ctx context.Context, a Agent, s *Sibling) error {
		fa, ok := a.(*fakeAgent)
		if !ok {
			return fmt.Errorf("not a fake agent")
		}
		if fa.id != s.ID {
			return fmt.Errorf("misbound agent %q for %s", fa.id, s.ID)
		}
		for i := 0; i < 2; i++ {
			r, err := a.Exec(ctx, []string{"bump"}, nil, 0)
			if err != nil {
				return err
			}
			if r.ExitCode != 0 {
				return fmt.Errorf("bump exit %d", r.ExitCode)
			}
		}
		if r, err := a.Exec(ctx, []string{"ping"}, nil, 0); err != nil || r.Stdout != "pong" {
			return fmt.Errorf("ping = %+v, %v", r, err)
		}
		return nil
	})

	running, err := Run(ctx, sibs, l, w)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(running) != len(sibs) {
		t.Fatalf("got %d running, want %d", len(running), len(sibs))
	}
	for _, r := range running {
		fa := l.agents[r.Sibling.ID]
		if fa.count != 2 {
			t.Errorf("%s count = %d, want 2 (cross-talk?)", r.Sibling.ID, fa.count)
		}
		if fa.stopped {
			t.Errorf("%s stopped unexpectedly", r.Sibling.ID)
		}
	}
	// Clean up.
	if err := Stop(ctx, running, l); err != nil {
		t.Fatalf("stop: %v", err)
	}
	for _, r := range running {
		if !l.stopped[r.Sibling.ID] {
			t.Errorf("%s not stopped", r.Sibling.ID)
		}
	}
}

func TestRunStopsAllOnError(t *testing.T) {
	ctx := context.Background()
	sibs := []*Sibling{{ID: "sib-000"}, {ID: "sib-001"}, {ID: "sib-002"}}
	l := newFakeLauncher()

	w := WorkloadFunc(func(ctx context.Context, a Agent, s *Sibling) error {
		if s.ID == "sib-002" {
			return fmt.Errorf("injected failure")
		}
		_, err := a.Exec(ctx, []string{"bump"}, nil, 0)
		return err
	})

	running, err := Run(ctx, sibs, l, w)
	if err == nil {
		t.Fatal("want error")
	}
	if running != nil {
		t.Fatalf("running = %v, want nil on error", running)
	}
	for _, s := range sibs {
		if !l.stopped[s.ID] {
			t.Errorf("%s not stopped after error", s.ID)
		}
	}
}

func TestStartStopsOnLaunchFailure(t *testing.T) {
	ctx := context.Background()
	sibs := []*Sibling{{ID: "sib-000"}, {ID: "sib-001"}}
	l := newFakeLauncher()

	orig := l.startFn
	count := 0
	l.startFn = func(ctx context.Context, s *Sibling) (Agent, error) {
		count++
		if count == 2 {
			return nil, fmt.Errorf("launch failed")
		}
		return orig(ctx, s)
	}

	if _, err := Start(ctx, sibs, l); err == nil {
		t.Fatal("want error")
	}
	if !l.stopped["sib-000"] {
		t.Error("sib-000 not stopped after sib-001 failed to start")
	}
}
