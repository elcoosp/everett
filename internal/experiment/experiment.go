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
	"regexp"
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
			logs = append(logs, fmt.Sprintf("load %s for %s", step.Load.Script, step.Load.Duration))
		}
	}
	// Evaluate oracles (stubbed until guestd integration over vsock).
	oracleResults, err := r.evaluateOracles()
	if err != nil {
		verdict = VerdictError
		logs = append(logs, fmt.Sprintf("oracle evaluation error: %v", err))
	} else {
		for _, or := range oracleResults {
			logs = append(logs, or.detail)
			if !or.passed {
				verdict = VerdictFail
			}
		}
	}
	return BranchResult{Branch: key, Verdict: verdict, Timeline: timeline, Logs: logs}, nil
}

// oracleResult is the outcome of evaluating one oracle.
type oracleResult struct {
	oracle Oracle
	passed bool
	detail string
}

func (r *Runner) evaluateOracles() ([]oracleResult, error) {
	var results []oracleResult
	for _, oracle := range r.matrix.Oracles {
		switch {
		case oracle.Exec != nil:
			// Stub: exec oracle passes until guestd integration.
			results = append(results, oracleResult{oracle: oracle, passed: true,
				detail: fmt.Sprintf("exec oracle %s: %s (stub: pass)", oracle.Exec.VM, oracle.Exec.Cmd)})
		case oracle.HTTP != nil:
			// Stub: HTTP oracle passes until guestd integration.
			results = append(results, oracleResult{oracle: oracle, passed: true,
				detail: fmt.Sprintf("http oracle %s expect %d (stub: pass)", oracle.HTTP.URL, oracle.HTTP.Expect)})
		case oracle.Log != nil:
			re, err := regexp.Compile(oracle.Log.Deny)
			if err != nil {
				return nil, fmt.Errorf("log oracle deny regex %q: %w", oracle.Log.Deny, err)
			}
			// Stub: no logs to scan yet, so no match -> pass.
			results = append(results, oracleResult{oracle: oracle, passed: true,
				detail: fmt.Sprintf("log oracle deny %q (stub: no logs scanned)", oracle.Log.Deny)})
			_ = re
		}
	}
	return results, nil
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

// Compute compares branch results and populates DiskDiff and TimelineDiff.
func (d *Diff) Compute(resA, resB *BranchResult) {
	// Disk diff: compare logs line by line.
	seenA := make(map[string]bool)
	for _, l := range resA.Logs {
		seenA[l] = true
	}
	for _, l := range resB.Logs {
		if !seenA[l] {
			d.DiskDiff = append(d.DiskDiff, l)
		}
	}
	// Timeline diff: compare step actions.
	seenATimeline := make(map[string]bool)
	for _, e := range resA.Timeline {
		seenATimeline[e.Action+e.Detail] = true
	}
	for _, e := range resB.Timeline {
		if !seenATimeline[e.Action+e.Detail] {
			d.TimelineDiff = append(d.TimelineDiff, e.Action+":"+e.Detail)
		}
	}
}

// Bisect searches a sequence of steps by forking from intermediate Cuts.
type Bisect struct {
	Steps []Step
	Bad   int // index of first known-bad step
}

// Find performs binary search over steps to locate the first bad step.
// evaluate(i) should return true if step i is bad.
func (b *Bisect) Find(evaluate func(int) bool) int {
	lo, hi := 0, b.Bad
	for lo < hi {
		mid := (lo + hi) / 2
		if evaluate(mid) {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

// EvalLogOracle scans log text for a deny pattern; returns true if a violation
// is found (pattern matches). Used by guestd integration.
func EvalLogOracle(denyRegex string, logText []string) (bool, error) {
	re, err := regexp.Compile(denyRegex)
	if err != nil {
		return false, err
	}
	for _, line := range logText {
		if re.MatchString(line) {
			return true, nil
		}
	}
	return false, nil
}
