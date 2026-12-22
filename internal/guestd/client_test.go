package guestd

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
)

type fakeReq struct {
	ID        uint64            `json:"id"`
	Op        string            `json:"op"`
	Argv      []string          `json:"argv"`
	Env       map[string]string `json:"env"`
	Cwd       string            `json:"cwd"`
	TimeoutMS int64             `json:"timeout_ms"`
	Seed      uint64            `json:"seed"`
	Action    string            `json:"action"`
	ValueNS   *uint64           `json:"value_ns"`
}

func okResult(id uint64, v any) Response {
	raw, _ := json.Marshal(v)
	return Response{ID: id, OK: true, Result: raw}
}

func startFake(t *testing.T, handler func(fakeReq) Response) (*Client, func()) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	go func() {
		defer func() { _ = serverConn.Close() }()
		for {
			var req fakeReq
			if err := readFrame(serverConn, &req); err != nil {
				return
			}
			resp := handler(req)
			body, _ := json.Marshal(resp)
			_ = writeFrame(serverConn, body)
		}
	}()
	return NewClient(clientConn), func() { _ = clientConn.Close() }
}

func TestClientExecOKForwardsFields(t *testing.T) {
	var got fakeReq
	c, cleanup := startFake(t, func(req fakeReq) Response {
		got = req
		return okResult(req.ID, ExecResult{ExitCode: 0, Stdout: "hi\n", Stderr: ""})
	})
	defer cleanup()

	var out ExecResult
	env := map[string]string{"FOO": "bar"}
	if err := c.Exec(context.Background(), []string{"echo", "hi"}, env, 2500, &out); err != nil {
		t.Fatalf("exec: %v", err)
	}
	if out.ExitCode != 0 || out.Stdout != "hi\n" {
		t.Fatalf("result = %+v", out)
	}
	if got.Op != "exec" || len(got.Argv) != 2 || got.Argv[1] != "hi" {
		t.Fatalf("bad request: %+v", got)
	}
	if got.Env["FOO"] != "bar" {
		t.Errorf("env not forwarded: %v", got.Env)
	}
	if got.TimeoutMS != 2500 {
		t.Errorf("timeout_ms = %d, want 2500", got.TimeoutMS)
	}
}

func TestClientExecError(t *testing.T) {
	c, cleanup := startFake(t, func(req fakeReq) Response {
		if req.Argv[0] == "fail" {
			return Response{ID: req.ID, OK: false, Error: "boom"}
		}
		return okResult(req.ID, ExecResult{ExitCode: 0})
	})
	defer cleanup()

	var out ExecResult
	err := c.Exec(context.Background(), []string{"fail"}, nil, 0, &out)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("want boom error, got %v", err)
	}
}

func TestClientEmptyArgv(t *testing.T) {
	c, cleanup := startFake(t, func(req fakeReq) Response { return okResult(req.ID, ExecResult{}) })
	defer cleanup()
	var out ExecResult
	if err := c.Exec(context.Background(), nil, nil, 0, &out); err == nil {
		t.Fatal("want error for empty argv")
	}
}

func TestClientHealth(t *testing.T) {
	c, cleanup := startFake(t, func(req fakeReq) Response {
		if req.Op != "health" {
			t.Errorf("op = %q, want health", req.Op)
		}
		return okResult(req.ID, HealthResult{OK: true, PID: 4242, UptimeNS: 12345})
	})
	defer cleanup()

	var h HealthResult
	if err := c.Health(context.Background(), &h); err != nil {
		t.Fatalf("health: %v", err)
	}
	if !h.OK || h.PID != 4242 || h.UptimeNS != 12345 {
		t.Fatalf("health = %+v", h)
	}
}

func TestClientReseed(t *testing.T) {
	c, cleanup := startFake(t, func(req fakeReq) Response {
		if req.Op != "reseed" || req.Seed != 77 {
			t.Errorf("bad reseed req: %+v", req)
		}
		return okResult(req.ID, ReseedResult{OK: true})
	})
	defer cleanup()

	var r ReseedResult
	if err := c.Reseed(context.Background(), 77, &r); err != nil {
		t.Fatalf("reseed: %v", err)
	}
	if !r.OK {
		t.Fatalf("reseed not ok: %+v", r)
	}
}

func TestClientClockReadAndSet(t *testing.T) {
	c, cleanup := startFake(t, func(req fakeReq) Response {
		switch req.Action {
		case "read":
			return okResult(req.ID, ClockResult{MonotonicNS: 999})
		case "set_monotonic":
			if req.ValueNS == nil || *req.ValueNS != 424242 {
				t.Errorf("bad set value: %+v", req.ValueNS)
			}
			return okResult(req.ID, ClockResult{MonotonicNS: 424242})
		default:
			t.Errorf("bad action %q", req.Action)
			return Response{ID: req.ID, OK: false, Error: "bad action"}
		}
	})
	defer cleanup()

	var cr ClockResult
	if err := c.ClockRead(context.Background(), &cr); err != nil || cr.MonotonicNS != 999 {
		t.Fatalf("clock read = %+v, %v", cr, err)
	}
	if err := c.ClockSetMonotonic(context.Background(), 424242, &cr); err != nil || cr.MonotonicNS != 424242 {
		t.Fatalf("clock set = %+v, %v", cr, err)
	}
}

func TestClientIDMismatch(t *testing.T) {
	c, cleanup := startFake(t, func(req fakeReq) Response {
		return okResult(req.ID+1, ExecResult{ExitCode: 0})
	})
	defer cleanup()

	var out ExecResult
	if err := c.Exec(context.Background(), []string{"x"}, nil, 0, &out); err == nil || !strings.Contains(err.Error(), "id mismatch") {
		t.Fatalf("want id mismatch, got %v", err)
	}
}

func TestClientServerClose(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	c := NewClient(clientConn)
	_ = serverConn.Close() // simulate peer close
	defer func() { _ = clientConn.Close() }()

	var out ExecResult
	if err := c.Exec(context.Background(), []string{"x"}, nil, 0, &out); err == nil {
		t.Fatal("want error after server close")
	}
}
