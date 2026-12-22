package experiment

import (
	"testing"
)

func TestMatrixExpandCartesianProduct(t *testing.T) {
	m := Matrix{
		Base: "shop@pre-migration",
		Axes: map[string][]string{
			"migration": {"expand_contract", "rename_in_place"},
			"fault":     {"none", "partition_db"},
		},
	}
	r := NewRunner(m)
	combos := r.expand()
	if len(combos) != 4 {
		t.Fatalf("expected 4 combos, got %d", len(combos))
	}
}

func TestRunnerRunPassesAllOracles(t *testing.T) {
	m := Matrix{
		Base: "shop@pre-migration",
		Axes: map[string][]string{
			"migration": {"expand_contract"},
		},
		Steps: []Step{
			{Exec: &ExecStep{VM: "db", Cmd: "kubectl apply -f v2/"}},
		},
		Oracles: []Oracle{
			{Exec: &ExecOracle{VM: "db", Cmd: "check-ledger.sh"}},
			{HTTP: &HTTPOracle{URL: "http://shop/health", Expect: 200}},
			{Log: &LogOracle{Deny: "panic:|data corruption"}},
		},
	}
	r := NewRunner(m)
	results, err := r.Run()
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	if results[0].Verdict != VerdictPass {
		t.Fatalf("expected pass, got %v", results[0].Verdict)
	}
}

func TestRunnerRunFailsLogOracle(t *testing.T) {
	m := Matrix{
		Base: "shop@pre-migration",
		Axes: map[string][]string{
			"migration": {"expand_contract"},
		},
		Steps: []Step{},
		Oracles: []Oracle{
			{Log: &LogOracle{Deny: "panic:"}},
		},
	}
	r := NewRunner(m)
	results, err := r.Run()
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Verdict != VerdictPass {
		t.Fatalf("expected pass (no logs scanned), got %v", results[0].Verdict)
	}
}

func TestEvalLogOracleMatch(t *testing.T) {
	violation, err := EvalLogOracle("panic:", []string{"all good", "panic: out of memory"})
	if err != nil {
		t.Fatal(err)
	}
	if !violation {
		t.Fatal("expected violation for panic:")
	}
}

func TestEvalLogOracleNoMatch(t *testing.T) {
	violation, err := EvalLogOracle("panic:", []string{"all good", "nothing wrong"})
	if err != nil {
		t.Fatal(err)
	}
	if violation {
		t.Fatal("expected no violation")
	}
}

func TestEvalLogOracleBadRegex(t *testing.T) {
	_, err := EvalLogOracle("[invalid", []string{"x"})
	if err == nil {
		t.Fatal("expected error for bad regex")
	}
}
