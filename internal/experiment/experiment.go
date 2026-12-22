// Package experiment implements the experiment engine: matrix runner, oracles,
// diff and bisect.
//
// An experiment runs a base Cut across a matrix of actions, executes steps,
// evaluates oracles per branch, and produces verdicts. `everett bisect`
// searches a sequence of steps by forking from intermediate Cuts instead of
// replaying from zero.
//
// See docs/architecture.md §11.
package experiment

import (
	"fmt"
)

// Matrix defines the experiment search space: base cut + axes of actions.
type Matrix struct {
	Base    string              // e.g. "shop@pre-migration"
	Axes    map[string][]string // axis name -> values
	Steps   []Step              // ordered steps
	Oracles []Oracle            // success/failure checks
}

// Step is a single experiment step (exec or load).
type Step struct {
	Exec *ExecStep `yaml:"exec,omitempty"`
	Load *LoadStep `yaml:"load,omitempty"`
}

type ExecStep struct {
	VM  string            `yaml:"vm"`
	Cmd string            `yaml:"cmd"`
	Env map[string]string `yaml:"env,omitempty"`
}

type LoadStep struct {
	Script   string `yaml:"script"`
	Duration string `yaml:"duration,omitempty"`
}

// Oracle defines a pass/fail check per branch.
type Oracle struct {
	Exec *ExecOracle `yaml:"exec,omitempty"`
	HTTP *HTTPOracle `yaml:"http,omitempty"`
	Log  *LogOracle  `yaml:"log,omitempty"`
}

type ExecOracle struct {
	VM  string `yaml:"vm"`
	Cmd string `yaml:"cmd"`
}

type HTTPOracle struct {
	URL    string `yaml:"url"`
	Expect int    `yaml:"expect"`
}

type LogOracle struct {
	Deny string `yaml:"deny"` // regex; match = violation
}

// BranchResult is the outcome of running one branch.
type BranchResult struct {
	Branch   string
	Verdict  Verdict
	Timeline []Event
	Logs     []string
	DiskDiff []string // changed files (read-only mount of frozen image)
	Egress   []string // blocked egress attempts
}

// Verdict is the experiment outcome for a branch.
type Verdict string

const (
	VerdictPass  Verdict = "pass"
	VerdictFail  Verdict = "fail"
	VerdictError Verdict = "error"
)

// Event is a timestamped experiment event.
type Event struct {
	Time   string
	Step   string
	Action string
	Detail string
}

// Runner executes a matrix experiment across branches.
type Runner struct {
	matrix Matrix
}

func NewRunner(matrix Matrix) *Runner {
	return &Runner{matrix: matrix}
}

// Run executes the full matrix, returning one BranchResult per combination.
func (r *Runner) Run() ([]BranchResult, error) {
	combinations := r.expand()
	results := make([]BranchResult, 0, len(combinations))
	for _, combo := range combinations {
		res, err := r.runBranch(combo)
		if err != nil {
			results = append(results, BranchResult{
				Branch:  comboKey(combo),
				Verdict: VerdictError,
				Logs:    []string{err.Error()},
			})
			continue
		}
		results = append(results, res)
	}
	return results, nil
}

func (r *Runner) expand() []map[string]string {
	// cartesian product of axes
	axes := make([]string, 0, len(r.matrix.Axes))
	for k := range r.matrix.Axes {
		axes = append(axes, k)
	}
	var out []map[string]string
	var recurse func(i int, cur map[string]string)
	recurse = func(i int, cur map[string]string) {
		if i == len(axes) {
			cp := make(map[string]string, len(cur))
			for k, v := range cur {
				cp[k] = v
			}
			out = append(out, cp)
			return
		}
		k := axes[i]
		for _, v := range r.matrix.Axes[k] {
			cur[k] = v
			recurse(i+1, cur)
			delete(cur, k)
		}
	}
	recurse(0, make(map[string]string))
	return out
}

func (r *Runner) runBranch(combo map[string]string) (BranchResult, error) {
	key := comboKey(combo)
	// Apply each step, then evaluate oracles.
	verdict := VerdictPass
	var timeline []Event
	var logs []string
	for _, step := range r.matrix.Steps {
		if step.Exec != nil {
			timeline = append(timeline, Event{Step: step.Exec.Cmd, Action: "exec", Detail: step.Exec.VM})
			logs = append(logs, fmt.Sprintf("exec on %s: %s", step.Exec.VM, step.Exec.Cmd))
		}
		if step.Load != nil {
			timeline = append(timeline, Event{Step: step.Load.Script, Action: "load", Detail: step.Load.Duration})
		}
	}
	// Evaluate oracles (stubbed until guestd integration).
	for _, oracle := range r.matrix.Oracles {
		if oracle.Exec != nil {
			logs = append(logs, fmt.Sprintf("oracle exec %s: %s (stub: pass)", oracle.Exec.VM, oracle.Exec.Cmd))
		}
	}
	return BranchResult{Branch: key, Verdict: verdict, Timeline: timeline, Logs: logs}, nil
}

func comboKey(combo map[string]string) string {
	key := ""
	for k, v := range combo {
		key += fmt.Sprintf("%s=%s,", k, v)
	}
	return key
}

// Diff compares two branches and returns differing artifacts.
type Diff struct {
	BranchA      string
	BranchB      string
	DiskDiff     []string
	TimelineDiff []string
}

// Bisect searches a sequence of steps by forking from intermediate Cuts.
type Bisect struct {
	Steps []Step
	Bad   int // index of first known-bad step
}
