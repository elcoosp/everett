package experiment

import (
	"testing"
)

func TestMatrixExpand(t *testing.T) {
	m := Matrix{
		Base: "shop@pre-migration",
		Axes: map[string][]string{
			"strategy": {"rolling", "blue-green"},
			"fault":    {"none", "delay"},
		},
		Steps: []Step{
			{Exec: &ExecStep{VM: "vm1", Cmd: "echo hi"}},
		},
		Oracles: []Oracle{},
	}
	r := NewRunner(m)
	combos := r.expand()
	if len(combos) != 4 {
		t.Errorf("expand = %d combos, want 4", len(combos))
	}
}

func TestRunnerRunStubs(t *testing.T) {
	m := Matrix{
		Base: "shop@pre-migration",
		Axes: map[string][]string{
			"x": {"a", "b"},
		},
		Steps: []Step{
			{Exec: &ExecStep{VM: "vm1", Cmd: "echo hi"}},
		},
		Oracles: []Oracle{
			{Exec: &ExecOracle{VM: "vm1", Cmd: "echo hi"}},
			{HTTP: &HTTPOracle{URL: "http://example.com", Expect: 200}},
			{Log: &LogOracle{Deny: "ERROR"}},
		},
	}
	r := NewRunner(m)
	results, err := r.Run()
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(results) != 2 {
		t.Errorf("results = %d, want 2", len(results))
	}
	for _, res := range results {
		if res.Verdict != VerdictPass {
			t.Errorf("Verdict = %v, want pass", res.Verdict)
		}
	}
}

func TestEvalLogOracle(t *testing.T) {
	violated, err := EvalLogOracle("ERROR", []string{"info line", "ERROR: something bad"})
	if err != nil {
		t.Fatalf("EvalLogOracle: %v", err)
	}
	if !violated {
		t.Error("expected violation for ERROR pattern")
	}

	violated, err = EvalLogOracle("ERROR", []string{"info line", "debug line"})
	if err != nil {
		t.Fatalf("EvalLogOracle: %v", err)
	}
	if violated {
		t.Error("expected no violation for clean logs")
	}

	_, err = EvalLogOracle("[invalid", []string{"line"})
	if err == nil {
		t.Error("expected error for invalid regex")
	}
}

func TestDiffCompute(t *testing.T) {
	d := &Diff{BranchA: "a", BranchB: "b"}
	resA := &BranchResult{
		Branch: "a",
		Logs:   []string{"log1", "log2"},
		Timeline: []Event{
			{Action: "exec", Detail: "cmd1"},
		},
	}
	resB := &BranchResult{
		Branch: "b",
		Logs:   []string{"log1", "log3"},
		Timeline: []Event{
			{Action: "exec", Detail: "cmd2"},
		},
	}
	d.Compute(resA, resB)
	if len(d.DiskDiff) != 1 || d.DiskDiff[0] != "log3" {
		t.Errorf("DiskDiff = %v, want [log3]", d.DiskDiff)
	}
	if len(d.TimelineDiff) != 1 || d.TimelineDiff[0] != "exec:cmd2" {
		t.Errorf("TimelineDiff = %v, want [exec:cmd2]", d.TimelineDiff)
	}
}

func TestBisectFind(t *testing.T) {
	b := &Bisect{Bad: 5}
	firstBad := b.Find(func(i int) bool { return i >= 5 })
	if firstBad != 5 {
		t.Errorf("Find = %d, want 5", firstBad)
	}

	b2 := &Bisect{Bad: 0}
	firstBad = b2.Find(func(i int) bool { return i >= 0 })
	if firstBad != 0 {
		t.Errorf("Find = %d, want 0", firstBad)
	}
}

func TestVerdictConstants(t *testing.T) {
	if VerdictPass != "pass" || VerdictFail != "fail" || VerdictError != "error" {
		t.Error("Verdict constants incorrect")
	}
}

func TestCompileLogOracleDeny(t *testing.T) {
	m := Matrix{
		Base: "shop@x",
		Oracles: []Oracle{
			{Log: &LogOracle{Deny: "\\"}},
		},
	}
	r := NewRunner(m)
	results, err := r.Run()
	if err != nil {
		t.Fatalf("Run should not return error; it captures oracle errors in results: %v", err)
	}
	if len(results) == 0 {
		t.Fatal("expected at least one result")
	}
	if results[0].Verdict != VerdictError {
		t.Errorf("expected VerdictError, got %v", results[0].Verdict)
	}
}
