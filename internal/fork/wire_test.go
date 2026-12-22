package fork

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"testing"

	"everett/internal/guestd"
)

// wireReq mirrors the guestd request fields the client can send.
type wireReq struct {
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

type wireResp struct {
	ID     uint64          `json:"id"`
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

func writeWireFrame(w io.Writer, body []byte) error {
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(body)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(body)
	return err
}

func readWireFrame(r io.Reader, out any) error {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return err
	}
	buf := make([]byte, binary.LittleEndian.Uint32(hdr[:]))
	if _, err := io.ReadFull(r, buf); err != nil {
		return err
	}
	return json.Unmarshal(buf, out)
}

// serveWireConn speaks the guestd protocol on one connection with a private
// per-connection counter, so siblings are independent at the wire level too.
func serveWireConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	count := 0
	hdr := make([]byte, 4)
	respond := func(id uint64, ok bool, v any, errMsg string) {
		raw, _ := json.Marshal(v)
		resp := wireResp{ID: id, OK: ok, Error: errMsg}
		if ok {
			resp.Result = raw
		}
		body, _ := json.Marshal(resp)
		_ = writeWireFrame(conn, body)
	}
	for {
		if _, err := io.ReadFull(conn, hdr); err != nil {
			return
		}
		body := make([]byte, binary.LittleEndian.Uint32(hdr[:]))
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		var req wireReq
		if err := json.Unmarshal(body, &req); err != nil {
			return
		}
		switch req.Op {
		case "exec":
			if len(req.Argv) == 0 {
				respond(req.ID, false, nil, "empty argv")
				continue
			}
			switch req.Argv[0] {
			case "bump":
				count++
				respond(req.ID, true, guestd.ExecResult{ExitCode: 0, Stdout: fmt.Sprintf("%d", count)}, "")
			case "ping":
				respond(req.ID, true, guestd.ExecResult{ExitCode: 0, Stdout: "pong"}, "")
			default:
				respond(req.ID, false, nil, "unknown command")
			}
		case "health":
			respond(req.ID, true, guestd.HealthResult{OK: true, PID: uint32(count + 1), UptimeNS: uint64(count)}, "")
		case "reseed":
			respond(req.ID, true, guestd.ReseedResult{OK: true}, "")
		case "clock":
			respond(req.ID, true, guestd.ClockResult{MonotonicNS: uint64(count)}, "")
		default:
			respond(req.ID, false, nil, "unknown op")
		}
	}
}

type wireLauncher struct {
	socket  string
	mu      sync.Mutex
	clients map[string]*guestd.Client
}

func newWireLauncher(socket string) *wireLauncher {
	return &wireLauncher{socket: socket, clients: map[string]*guestd.Client{}}
}

func (l *wireLauncher) Start(ctx context.Context, s *Sibling) (Agent, error) {
	c, err := guestd.DialUnix(l.socket)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	l.clients[s.ID] = c
	l.mu.Unlock()
	return NewGuestdAgent(c), nil
}

func (l *wireLauncher) Stop(ctx context.Context, s *Sibling) error {
	l.mu.Lock()
	c := l.clients[s.ID]
	delete(l.clients, s.ID)
	l.mu.Unlock()
	if c == nil {
		return nil
	}
	return c.Close()
}

func startWireServer(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "guestd.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveWireConn(conn)
		}
	}()
	return path
}

// TestRunWithRealGuestdClient exercises the real guestd client + adapter over
// the wire with per-connection state, proving orchestration isolation without
// a VM (VM launch itself needs BUG-0001-free nested virt; see docs).
func TestRunWithRealGuestdClient(t *testing.T) {
	ctx := context.Background()
	l := newWireLauncher(startWireServer(t))
	sibs := []*Sibling{{ID: "sib-000"}, {ID: "sib-001"}, {ID: "sib-002"}}

	w := WorkloadFunc(func(ctx context.Context, a Agent, s *Sibling) error {
		for i := 0; i < 2; i++ {
			r, err := a.Exec(ctx, []string{"bump"}, nil, 0)
			if err != nil {
				return err
			}
			if want := fmt.Sprintf("%d", i+1); r.Stdout != want {
				return fmt.Errorf("%s bump %d = %q, want %q", s.ID, i+1, r.Stdout, want)
			}
		}
		if r, err := a.Exec(ctx, []string{"ping"}, nil, 0); err != nil || r.Stdout != "pong" {
			return fmt.Errorf("%s ping = %+v, %v", s.ID, r, err)
		}
		return nil
	})

	running, err := Run(ctx, sibs, l, w)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	// A third bump on each sibling must be independent (== 3, not shared).
	for _, r := range running {
		res, err := r.Agent.Exec(ctx, []string{"bump"}, nil, 0)
		if err != nil {
			t.Fatalf("%s: %v", r.Sibling.ID, err)
		}
		if res.Stdout != "3" {
			t.Errorf("%s third bump = %q, want 3 (cross-talk?)", r.Sibling.ID, res.Stdout)
		}
	}
	if err := Stop(ctx, running, l); err != nil {
		t.Fatalf("stop: %v", err)
	}
}
