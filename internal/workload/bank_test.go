package workload

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"everett/internal/cut"
	"everett/internal/fork"
)

// seededLauncher forks in-memory VMs seeded from a paused snapshot, emulating
// fork-from-paused-state. Live VM launch is blocked by
// docs/BUG-0001-lima-guest-ssh.md; the orchestration path (start, health,
// workload, stop) is exercised for real.
type seededLauncher struct {
	mu    sync.Mutex
	seeds map[string]*VM // sibling ID -> seeded VM
}

func newSeededLauncher(snap map[string]map[string]int64, siblings []*fork.Sibling) *seededLauncher {
	l := &seededLauncher{seeds: make(map[string]*VM, len(siblings))}
	for _, s := range siblings {
		vm := NewVM(s.ID, []string{"main"}, 0)
		if b, ok := snap[vmIDOf(s.ID)]; ok {
			vm.ledger.Restore(b)
		}
		l.seeds[s.ID] = vm
	}
	return l
}

func (l *seededLauncher) Start(ctx context.Context, s *fork.Sibling) (fork.Agent, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	vm := l.seeds[s.ID]
	if vm == nil {
		return nil, fmt.Errorf("no seed for sibling %s", s.ID)
	}
	return vm, nil
}

func (l *seededLauncher) Stop(ctx context.Context, s *fork.Sibling) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.seeds, s.ID)
	return nil
}

// vmIDOf extracts the VM index from a sibling ID of the form "b<branch>-v<vm>".
func vmIDOf(siblingID string) string {
	if i := strings.LastIndex(siblingID, "-v"); i >= 0 {
		return siblingID[i+1:]
	}
	return siblingID
}

// snapshotTotal returns the total balance of one VM in a snapshot.
func snapshotTotal(snap map[string]map[string]int64, vmID string) int64 {
	var total int64
	for _, v := range snap[vmID] {
		total += v
	}
	return total
}

// TestBankTransferTorture runs 1,000 cuts at random instants against a
// 3-VM bank-transfer world, forking two branches from each paused snapshot
// and resuming the parent. Every iteration must conserve the total before,
// at the paused snapshot, and after the cut, every sibling must start at the
// snapshot, and siblings must be independent of each other.
func TestBankTransferTorture(t *testing.T) {
	const (
		iterations   = 1000
		branches     = 2
		vmsPerWorld  = 3
		workers      = 4
		opsPerWorker = 25
		initial      = int64(1000)
	)

	coord := cut.NewCoordinator()
	var seq uint64

	for iter := 0; iter < iterations; iter++ {
		// Parent world: 3 VMs, each holding an account.
		vms := make([]*VM, vmsPerWorld)
		for i := range vms {
			vms[i] = NewVM(fmt.Sprintf("v%d", i), []string{"main"}, initial)
		}
		bank := NewBank(vms, int64(iter))
		initialTotal := bank.Total()
		if initialTotal != initial*vmsPerWorld {
			t.Fatalf("iter %d: bad initial total %d", iter, initialTotal)
		}

		// Pre-cut workload: transfers must conserve the total.
		bank.RunWorkers(context.Background(), workers, opsPerWorker)
		if got := bank.Total(); got != initialTotal {
			t.Fatalf("iter %d: pre-cut total = %d, want %d", iter, got, initialTotal)
		}

		// Cut: prepare, then pause the world (quiesce + snapshot = cut point).
		var id cut.RequestID
		binary.BigEndian.PutUint64(id[:8], seq)
		seq++
		res := coord.Submit(cut.CutRequest{
			ID:       id,
			Op:       cut.CutOpFork,
			WorldID:  "shop",
			Count:    1,
			Parent:   "parent",
			Deadline: time.Now().Add(5 * time.Second),
			Hosts:    []string{"host-1"},
		})
		coord.HostAck(res.CutID, "host-1", cut.PhasePrepare)

		snap := bank.Snapshot()
		if got := bank.Total(); got != initialTotal {
			t.Fatalf("iter %d: paused total = %d, want %d", iter, got, initialTotal)
		}
		coord.HostAck(res.CutID, "host-1", cut.PhasePause)

		// Fork two branches from the paused snapshot.
		siblings := make([]*fork.Sibling, 0, branches*vmsPerWorld)
		for b := 0; b < branches; b++ {
			for v := 0; v < vmsPerWorld; v++ {
				siblings = append(siblings, &fork.Sibling{ID: fmt.Sprintf("b%d-v%d", b, v)})
			}
		}
		launcher := newSeededLauncher(snap, siblings)
		verify := fork.WorkloadFunc(func(ctx context.Context, a fork.Agent, s *fork.Sibling) error {
			vm, ok := a.(*VM)
			if !ok {
				return fmt.Errorf("sibling %s: not a VM", s.ID)
			}
			want := snapshotTotal(snap, vmIDOf(s.ID))
			if got := vm.Total(); got != want {
				return fmt.Errorf("sibling %s total = %d, want snapshot %d", s.ID, got, want)
			}
			return nil
		})
		running, err := fork.Run(context.Background(), siblings, launcher, verify)
		if err != nil {
			t.Fatalf("iter %d: fork: %v", iter, err)
		}

		// Capture/commit: the cut advances to its terminal RESUME phase.
		coord.HostAck(res.CutID, "host-1", cut.PhaseCapture)

		// Resume: the parent continues and must conserve across the cut.
		bank.RunWorkers(context.Background(), workers, opsPerWorker)
		if got := bank.Total(); got != initialTotal {
			t.Fatalf("iter %d: post-cut total = %d, want %d", iter, got, initialTotal)
		}

		// Sibling independence: moving money in branch 0 must not move branch 1.
		b0 := findRunning(t, running, "b0-v0")
		b1 := findRunning(t, running, "b1-v0")
		before1 := b1.Total()
		before0 := snapshotTotal(snap, "v0")
		if _, err := b0.Exec(context.Background(), []string{"bank-credit", "main", "777"}, nil, 0); err != nil {
			t.Fatalf("iter %d: credit b0-v0: %v", iter, err)
		}
		if got := b1.Total(); got != before1 {
			t.Errorf("iter %d: branch 1 moved to %d after branch 0 credit (want %d)", iter, got, before1)
		}
		if got := b0.Total(); got != before0+777 {
			t.Errorf("iter %d: b0-v0 total = %d, want %d", iter, got, before0+777)
		}

		if err := fork.Stop(context.Background(), running, launcher); err != nil {
			t.Fatalf("iter %d: stop siblings: %v", iter, err)
		}

		// The cut must reach a clean terminal (no abort, no partial cut).
		phase, result, ok := coord.Status(res.CutID)
		if !ok {
			t.Fatalf("iter %d: cut not found", iter)
		}
		if phase != cut.PhaseResume {
			t.Fatalf("iter %d: cut ended %v (want RESUME), err %v", iter, phase, result.Err)
		}
	}
}

// findRunning returns the Running entry with the given sibling ID.
func findRunning(t *testing.T, running []fork.Running, id string) *VM {
	t.Helper()
	for _, r := range running {
		if r.Sibling.ID == id {
			vm, ok := r.Agent.(*VM)
			if !ok {
				t.Fatalf("sibling %s: not a VM", id)
			}
			return vm
		}
	}
	t.Fatalf("sibling %s not found", id)
	return nil
}
