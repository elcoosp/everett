// Package guestd is a client for the guestd control protocol
// (see guest/guestd/src/protocol.rs).
//
// Framing: 4-byte little-endian u32 length prefix followed by JSON. Maximum
// frame is 16 MiB. Requests are tagged by "op": exec, health, reseed, clock.
package guestd

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync/atomic"
)

const MaxFrame = 16 << 20

type execReq struct {
	ID        uint64            `json:"id"`
	Op        string            `json:"op"`
	Argv      []string          `json:"argv"`
	Env       map[string]string `json:"env"`
	Cwd       string            `json:"cwd,omitempty"`
	TimeoutMS int64             `json:"timeout_ms,omitempty"`
}

type healthReq struct {
	ID uint64 `json:"id"`
	Op string `json:"op"`
}

type reseedReq struct {
	ID   uint64 `json:"id"`
	Op   string `json:"op"`
	Seed uint64 `json:"seed"`
}

type clockReq struct {
	ID      uint64  `json:"id"`
	Op      string  `json:"op"`
	Action  string  `json:"action"`
	ValueNS *uint64 `json:"value_ns,omitempty"`
}

// Response is the guestd wire response.
type Response struct {
	ID     uint64          `json:"id"`
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// Typed results (guestd builds these; the host decodes them from Result).
type ExecResult struct {
	ExitCode int    `json:"exit_code"`
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
}

type HealthResult struct {
	OK       bool   `json:"ok"`
	PID      uint32 `json:"pid"`
	UptimeNS uint64 `json:"uptime_ns"`
}

type ReseedResult struct {
	OK bool `json:"ok"`
}

type ClockResult struct {
	MonotonicNS uint64 `json:"monotonic_ns"`
}

// Client is a framed guestd client. It is safe for concurrent use.
type Client struct {
	c    io.ReadWriteCloser
	next atomic.Uint64
}

// NewClient wraps an already-connected stream.
func NewClient(c io.ReadWriteCloser) *Client {
	return &Client{c: c}
}

// DialUnix connects to a guestd listening on a Unix socket.
func DialUnix(path string) (*Client, error) {
	c, err := net.Dial("unix", path)
	if err != nil {
		return nil, fmt.Errorf("guestd: dial %s: %w", path, err)
	}
	return NewClient(c), nil
}

// Close closes the underlying connection.
func (c *Client) Close() error { return c.c.Close() }

func (c *Client) send(ctx context.Context, id uint64, req any, out any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("guestd: marshal: %w", err)
	}
	if err := writeFrame(c.c, body); err != nil {
		return fmt.Errorf("guestd: write: %w", err)
	}
	var resp Response
	if err := readFrame(c.c, &resp); err != nil {
		return fmt.Errorf("guestd: read: %w", err)
	}
	if resp.ID != id {
		return fmt.Errorf("guestd: id mismatch: got %d want %d", resp.ID, id)
	}
	if !resp.OK {
		if resp.Error == "" {
			resp.Error = "unknown error"
		}
		return fmt.Errorf("guestd: %s", resp.Error)
	}
	if out != nil && len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, out); err != nil {
			return fmt.Errorf("guestd: decode result: %w", err)
		}
	}
	return nil
}

// Exec runs argv in the guest.
func (c *Client) Exec(ctx context.Context, argv []string, env map[string]string, timeoutMS int64, out *ExecResult) error {
	if len(argv) == 0 {
		return fmt.Errorf("guestd: empty argv")
	}
	if env == nil {
		env = map[string]string{}
	}
	id := c.next.Add(1)
	req := execReq{ID: id, Op: "exec", Argv: argv, Env: env, TimeoutMS: timeoutMS}
	return c.send(ctx, id, req, out)
}

// Health reports guest liveness.
func (c *Client) Health(ctx context.Context, out *HealthResult) error {
	id := c.next.Add(1)
	req := healthReq{ID: id, Op: "health"}
	return c.send(ctx, id, req, out)
}

// Reseed resets the guest PRNG seed.
func (c *Client) Reseed(ctx context.Context, seed uint64, out *ReseedResult) error {
	id := c.next.Add(1)
	req := reseedReq{ID: id, Op: "reseed", Seed: seed}
	return c.send(ctx, id, req, out)
}

// ClockRead returns the guest monotonic clock in nanoseconds.
func (c *Client) ClockRead(ctx context.Context, out *ClockResult) error {
	id := c.next.Add(1)
	req := clockReq{ID: id, Op: "clock", Action: "read"}
	return c.send(ctx, id, req, out)
}

// ClockSetMonotonic sets the guest monotonic clock.
func (c *Client) ClockSetMonotonic(ctx context.Context, ns uint64, out *ClockResult) error {
	id := c.next.Add(1)
	req := clockReq{ID: id, Op: "clock", Action: "set_monotonic", ValueNS: &ns}
	return c.send(ctx, id, req, out)
}

func writeFrame(w io.Writer, body []byte) error {
	if len(body) > MaxFrame {
		return fmt.Errorf("frame too large (%d bytes)", len(body))
	}
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(body)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(body)
	return err
}

func readFrame(r io.Reader, out any) error {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return io.EOF
		}
		return err
	}
	n := binary.LittleEndian.Uint32(hdr[:])
	if n > MaxFrame {
		return fmt.Errorf("frame too large (%d bytes)", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return err
	}
	return json.Unmarshal(buf, out)
}
