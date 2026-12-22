// Package workload implements the M2 consistency workloads that run across
// sibling VMs and are driven by the cut torture harness.
//
// The bank-transfer workload moves money between accounts hosted on different
// VMs of one world. A transfer is atomic with respect to the cut: the cut
// pauses every VM, so no transfer can straddle the cut point, and the total
// must be conserved before, at the paused snapshot, and after the cut.
//
// VMs in these tests are in-memory agents (see VM) because live-VM e2e is
// blocked by docs/BUG-0001-lima-guest-ssh.md; the orchestration (cut phases,
// fork-from-paused-state, resume, conservation) is exercised for real.
package workload

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"sync"

	"everett/internal/guestd"
)

// Ledger is the account book of one VM.
type Ledger struct {
	mu       sync.Mutex
	balances map[string]int64
}

// NewLedger creates a ledger with the given accounts, each holding initial.
func NewLedger(accounts []string, initial int64) *Ledger {
	l := &Ledger{balances: make(map[string]int64, len(accounts))}
	for _, a := range accounts {
		l.balances[a] = initial
	}
	return l
}

// Total returns the sum of all balances.
func (l *Ledger) Total() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var total int64
	for _, v := range l.balances {
		total += v
	}
	return total
}

// Balance returns the balance of acct and whether it exists.
func (l *Ledger) Balance(acct string) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	v, ok := l.balances[acct]
	return v, ok
}

// Snapshot returns a copy of the balances.
func (l *Ledger) Snapshot() map[string]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make(map[string]int64, len(l.balances))
	for a, v := range l.balances {
		out[a] = v
	}
	return out
}

// Restore replaces the balances with snap.
func (l *Ledger) Restore(snap map[string]int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.balances = make(map[string]int64, len(snap))
	for a, v := range snap {
		l.balances[a] = v
	}
}

// Debit withdraws amt from acct, failing on unknown accounts or insufficient
// funds. The caller must hold no other ledger lock.
func (l *Ledger) Debit(acct string, amt int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	bal, ok := l.balances[acct]
	if !ok {
		return fmt.Errorf("account %q not found", acct)
	}
	if bal < amt {
		return fmt.Errorf("insufficient funds: %s has %d, needs %d", acct, bal, amt)
	}
	l.balances[acct] = bal - amt
	return nil
}

// Credit deposits amt into acct, creating it if missing.
func (l *Ledger) Credit(acct string, amt int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.balances[acct] += amt
}

// VM is an in-memory sibling agent implementing fork.Agent. Exec understands
// a small bank command set so workloads and tests can drive it like a guest.
type VM struct {
	ID     string
	ledger *Ledger
}

// NewVM creates a VM with the given accounts, each holding initial.
func NewVM(id string, accounts []string, initial int64) *VM {
	return &VM{ID: id, ledger: NewLedger(accounts, initial)}
}

// Total returns the VM's total balance.
func (v *VM) Total() int64 { return v.ledger.Total() }

// Health implements fork.Agent.
func (v *VM) Health(ctx context.Context) (guestd.HealthResult, error) {
	return guestd.HealthResult{OK: true, PID: uint32(len(v.ID)) + 1}, nil
}

// Exec implements fork.Agent. Supported commands: ping, bank-total,
// bank-balance <acct>, bank-debit <acct> <amt>, bank-credit <acct> <amt>.
func (v *VM) Exec(ctx context.Context, argv []string, env map[string]string, timeoutMS int64) (guestd.ExecResult, error) {
	if len(argv) == 0 {
		return guestd.ExecResult{ExitCode: 2, Stderr: "empty argv"}, nil
	}
	fail := func(format string, args ...any) guestd.ExecResult {
		return guestd.ExecResult{ExitCode: 1, Stderr: fmt.Sprintf(format, args...)}
	}
	switch argv[0] {
	case "ping":
		return guestd.ExecResult{ExitCode: 0, Stdout: "pong"}, nil
	case "bank-total":
		return guestd.ExecResult{ExitCode: 0, Stdout: strconv.FormatInt(v.ledger.Total(), 10)}, nil
	case "bank-balance":
		if len(argv) < 2 {
			return fail("usage: bank-balance <acct>"), nil
		}
		bal, ok := v.ledger.Balance(argv[1])
		if !ok {
			return fail("unknown account %q", argv[1]), nil
		}
		return guestd.ExecResult{ExitCode: 0, Stdout: strconv.FormatInt(bal, 10)}, nil
	case "bank-debit":
		if len(argv) < 3 {
			return fail("usage: bank-debit <acct> <amt>"), nil
		}
		amt, err := strconv.ParseInt(argv[2], 10, 64)
		if err != nil {
			return fail("bad amount %q", argv[2]), nil
		}
		if err := v.ledger.Debit(argv[1], amt); err != nil {
			return fail("%v", err), nil
		}
		return guestd.ExecResult{ExitCode: 0}, nil
	case "bank-credit":
		if len(argv) < 3 {
			return fail("usage: bank-credit <acct> <amt>"), nil
		}
		amt, err := strconv.ParseInt(argv[2], 10, 64)
		if err != nil {
			return fail("bad amount %q", argv[2]), nil
		}
		v.ledger.Credit(argv[1], amt)
		return guestd.ExecResult{ExitCode: 0}, nil
	}
	return fail("unknown command %q", argv[0]), nil
}

// Bank is a set of VMs that transfer money between them. Transfer is atomic
// with respect to Snapshot and Restore: the mutex is held for the whole
// transfer, so a cut that quiesces the world and snapshots cannot observe a
// half-applied transfer.
type Bank struct {
	mu  sync.Mutex
	vms []*VM
	rng *rand.Rand
}

// NewBank creates a bank over the given VMs.
func NewBank(vms []*VM, seed int64) *Bank {
	return &Bank{vms: vms, rng: rand.New(rand.NewSource(seed))}
}

// Transfer moves amt from vms[from] to vms[to] atomically. It returns an
// error if the source has insufficient funds or the indices are invalid.
func (b *Bank) Transfer(from, to int, amt int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if from < 0 || from >= len(b.vms) || to < 0 || to >= len(b.vms) || from == to {
		return fmt.Errorf("invalid transfer %d->%d", from, to)
	}
	if err := b.vms[from].ledger.Debit("main", amt); err != nil {
		return err
	}
	b.vms[to].ledger.Credit("main", amt)
	return nil
}

// Total returns the sum of all VM balances.
func (b *Bank) Total() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	var total int64
	for _, v := range b.vms {
		total += v.ledger.Total()
	}
	return total
}

// Snapshot returns per-VM balances keyed by VM ID.
func (b *Bank) Snapshot() map[string]map[string]int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	snap := make(map[string]map[string]int64, len(b.vms))
	for _, v := range b.vms {
		snap[v.ID] = v.ledger.Snapshot()
	}
	return snap
}

// Restore installs snap into the VMs (used to seed forks from a paused cut).
func (b *Bank) Restore(snap map[string]map[string]int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, v := range b.vms {
		if s, ok := snap[v.ID]; ok {
			v.ledger.Restore(s)
		}
	}
}

// RunWorkers runs n workers performing random transfers until each completes
// opsPerWorker transfers or ctx is canceled. Insufficient-funds transfers are
// skipped but still count as operations. It returns when all workers stop.
func (b *Bank) RunWorkers(ctx context.Context, n, opsPerWorker int) {
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for k := 0; k < opsPerWorker; k++ {
				select {
				case <-ctx.Done():
					return
				default:
				}
				from := rng.Intn(len(b.vms))
				to := rng.Intn(len(b.vms) - 1)
				if to >= from {
					to++
				}
				amt := int64(1 + rng.Intn(100))
				_ = b.Transfer(from, to, amt)
			}
		}(b.rng.Int63())
	}
	wg.Wait()
}
