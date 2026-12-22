// Package cutcrash contains crash-injection tests for the cut protocol: the
// host agent (participant) runs in a child process so it can be SIGKILLed
// while the coordinator and control plane live in the test process.
package cutcrash

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"everett/internal/cut"
)

// TestKillAgentSIGKILLAtEachPhase kills the host agent with SIGKILL while a
// cut is waiting at each phase and verifies:
//   - the cut is genuinely stuck (non-terminal) with the agent dead,
//   - the control plane aborting leaves ABORT with an error (no partial cut),
//   - a restarted agent cannot revive the aborted cut (no resurrection),
//   - a fresh cut on the same world still completes (no poisoned coordinator).
func TestKillAgentSIGKILLAtEachPhase(t *testing.T) {
	cases := []struct {
		phase    cut.Phase
		ackPrior []cut.Phase
	}{
		{cut.PhasePrepare, nil},
		{cut.PhasePause, []cut.Phase{cut.PhasePrepare}},
		{cut.PhaseCapture, []cut.Phase{cut.PhasePrepare, cut.PhasePause}},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(string(tc.phase), func(t *testing.T) {
			coord := cut.NewCoordinator()
			res := submitCut(t, coord, "shop")
			agent := startHelper(t)

			// Bring the coordinator to the target phase and the agent through
			// the prior phases, acking each.
			for _, ph := range tc.ackPrior {
				drivePhase(t, coord, agent, res.CutID, ph)
			}

			// Put the agent into the target phase, then SIGKILL it before the
			// coordinator records the ack: the cut waits on a dead host.
			if _, err := agent.roundTrip("ACK", fmt.Sprintf("ENTER %s %s", res.CutID, tc.phase)); err != nil {
				t.Fatalf("enter %s: %v", tc.phase, err)
			}
			if err := agent.cmd.Process.Kill(); err != nil {
				t.Fatalf("kill agent: %v", err)
			}
			_ = agent.cmd.Wait()

			// The cut must be stuck (non-terminal) while the agent is dead.
			phase, _, ok := coord.Status(res.CutID)
			if !ok {
				t.Fatal("cut should be registered")
			}
			if phase == cut.PhaseAbort || phase == cut.PhaseResume {
				t.Fatalf("cut reached %v before the control plane reacted, want stuck", phase)
			}

			// Control plane reacts to the dead agent and aborts.
			coord.Abort(res.CutID)
			phase, result, ok := coord.Status(res.CutID)
			if !ok {
				t.Fatal("cut should still be registered after abort")
			}
			if phase != cut.PhaseAbort {
				t.Fatalf("phase = %v, want ABORT", phase)
			}
			if result.Err == nil {
				t.Error("abort should carry an error")
			}

			// No partial cut: no cut left in a non-terminal phase.
			for _, cid := range coord.List("shop") {
				if p, _, ok := coord.Status(cid); ok && p != cut.PhaseAbort && p != cut.PhaseResume {
					t.Errorf("cut %s left in non-terminal phase %v", cid, p)
				}
			}

			// A restarted agent must not revive the aborted cut: it re-enters
			// the phases and acks, but the coordinator stays ABORT.
			agent2 := startHelper(t)
			for _, ph := range append(append([]cut.Phase{}, tc.ackPrior...), tc.phase) {
				if _, err := agent2.roundTrip("ACK", fmt.Sprintf("ENTER %s %s", res.CutID, ph)); err != nil {
					t.Fatalf("restarted agent enter %s: %v", ph, err)
				}
				coord.HostAck(res.CutID, "host-1", ph)
			}
			if phase, _, ok := coord.Status(res.CutID); !ok || phase != cut.PhaseAbort {
				t.Errorf("aborted cut resurrected: phase = %v (ok=%v), want ABORT", phase, ok)
			}

			// Recovery: a fresh cut on the same world completes normally.
			// Reset the restarted agent so it begins IDLE (the participant
			// otherwise stays in the aborted cut's phase).
			if _, err := agent2.roundTrip("ACK", "RESET host-1 shop"); err != nil {
				t.Fatalf("reset restarted agent: %v", err)
			}
			res2 := submitCut(t, coord, "shop")
			for _, ph := range []cut.Phase{cut.PhasePrepare, cut.PhasePause, cut.PhaseCapture} {
				drivePhase(t, coord, agent2, res2.CutID, ph)
			}
			if phase, _, ok := coord.Status(res2.CutID); !ok || (phase != cut.PhaseResume && phase != cut.PhaseCommit) {
				t.Errorf("recovery cut ended %v (ok=%v), want RESUME/COMMIT", phase, ok)
			}
		})
	}
}

func submitCut(t *testing.T, coord *cut.Coordinator, world string) cut.CutResult {
	t.Helper()
	var id cut.RequestID
	binary.BigEndian.PutUint64(id[:8], uint64(time.Now().UnixNano()))
	res := coord.Submit(cut.CutRequest{
		ID:       id,
		Op:       cut.CutOpFork,
		WorldID:  world,
		Deadline: time.Now().Add(10 * time.Second),
		Hosts:    []string{"host-1"},
	})
	if res.CutID == "" {
		t.Fatal("submit failed")
	}
	return res
}

// drivePhase enters phase on the agent, waits for its ACK, and records it on
// the coordinator.
func drivePhase(t *testing.T, coord *cut.Coordinator, agent *agentProc, cutID string, phase cut.Phase) {
	t.Helper()
	if _, err := agent.roundTrip("ACK", fmt.Sprintf("ENTER %s %s", cutID, phase)); err != nil {
		t.Fatalf("enter %s: %v", phase, err)
	}
	coord.HostAck(cutID, "host-1", phase)
}

// agentProc is the child host agent (participant) controlled over stdin/stdout.
type agentProc struct {
	mu  sync.Mutex
	in  io.WriteCloser
	sc  *bufio.Scanner
	cmd *exec.Cmd
}

// startHelper launches a child test binary running the participant agent and
// waits for it to be ready.
func startHelper(t *testing.T) *agentProc {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess$", "--")
	cmd.Env = append(os.Environ(), "EVERT_HELPER=1")
	stin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	a := &agentProc{in: stin, sc: bufio.NewScanner(stout), cmd: cmd}
	if _, err := a.roundTrip("READY", "START host-1 shop"); err != nil {
		_ = cmd.Process.Kill()
		t.Fatalf("helper start: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})
	return a
}

// roundTrip sends a command to the agent and waits for a reply starting with
// wantPrefix (or an ERR line).
func (a *agentProc) roundTrip(wantPrefix, args string) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := fmt.Fprintf(a.in, "%s\n", args); err != nil {
		return "", err
	}
	for a.sc.Scan() {
		line := a.sc.Text()
		if strings.HasPrefix(line, wantPrefix) {
			return line, nil
		}
		if strings.HasPrefix(line, "ERR ") {
			return line, fmt.Errorf("%s", line)
		}
	}
	if err := a.sc.Err(); err != nil {
		return "", err
	}
	return "", fmt.Errorf("agent closed stdout waiting for %q", wantPrefix)
}

// TestHelperProcess is the child host agent: it reads START/ENTER commands
// from stdin and replies READY/ACK/ERR on stdout. It runs only when
// EVERT_HELPER=1 (re-exec by the crash test).
func TestHelperProcess(t *testing.T) {
	if os.Getenv("EVERT_HELPER") != "1" {
		t.Skip("helper process, spawned by TestKillAgentSIGKILLAtEachPhase")
	}
	in := bufio.NewScanner(os.Stdin)
	out := bufio.NewWriter(os.Stdout)
	send := func(format string, args ...any) {
		fmt.Fprintf(out, format, args...)
		out.Flush()
	}
	var p *cut.Participant
	for in.Scan() {
		fields := strings.Fields(in.Text())
		if len(fields) == 0 {
			continue
		}
		switch fields[0] {
		case "START":
			if len(fields) != 3 {
				send("ERR start usage\n")
				continue
			}
			p = cut.NewParticipant(fields[1], fields[2])
			send("READY\n")
		case "RESET":
			if len(fields) != 3 || p == nil {
				send("ERR reset usage\n")
				continue
			}
			p = cut.NewParticipant(fields[1], fields[2])
			send("ACK RESET OK\n")
		case "ENTER":
			if len(fields) != 3 || p == nil {
				send("ERR enter usage\n")
				continue
			}
			cutID := fields[1]
			ph := cut.Phase(fields[2])
			if err := p.EnterPhase(cutID, ph); err != nil {
				send("ERR %s %s %v\n", cutID, ph, err)
				continue
			}
			send("ACK %s %s OK\n", cutID, ph)
		default:
			send("ERR unknown %s\n", fields[0])
		}
	}
}
