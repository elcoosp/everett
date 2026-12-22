package seal

import (
	"context"
	"net"
	"testing"
)

func TestDenyModeBlocksAllEgress(t *testing.T) {
	g := New("world-1", ModeDeny)
	allowed, err := g.Check(context.Background(), "tcp", "payment.example.com:443")
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		t.Fatal("deny mode must block egress")
	}
	log := g.Log()
	if len(log) != 1 || log[0].Allowed {
		t.Fatal("deny attempt must be logged and marked not allowed")
	}
}

func TestAllowModePermitsListedHost(t *testing.T) {
	g := New("world-1", ModeAllow)
	g.AddRule(Rule{Hosts: []string{"api.internal.example.com"}})
	allowed, err := g.Check(context.Background(), "tcp", "api.internal.example.com:443")
	if err != nil {
		t.Fatal(err)
	}
	if !allowed {
		t.Fatal("allow mode must permit listed host")
	}
	allowed, err = g.Check(context.Background(), "tcp", "evil.example.com:443")
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		t.Fatal("allow mode must block unlisted host")
	}
}

func TestAllowModeCIDRMatch(t *testing.T) {
	g := New("world-1", ModeAllow)
	_, cidr, _ := net.ParseCIDR("10.0.0.0/24")
	g.AddRule(Rule{Network: cidr.String()})
	allowed, err := g.Check(context.Background(), "tcp", "10.0.0.55:80")
	if err != nil {
		t.Fatal(err)
	}
	if !allowed {
		t.Fatal("allow mode must permit CIDR match")
	}
	allowed, err = g.Check(context.Background(), "tcp", "192.168.1.1:80")
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		t.Fatal("allow mode must block non-CIDR host")
	}
}

func TestStubModeAllows(t *testing.T) {
	g := New("world-1", ModeStub)
	allowed, err := g.Check(context.Background(), "tcp", "anything.example.com:80")
	if err != nil {
		t.Fatal(err)
	}
	if !allowed {
		t.Fatal("stub mode must allow egress (declarative fakes)")
	}
	g.AddStubDNS("fake.example.com", "127.0.0.1")
	if ip := g.StubDNS("fake.example.com"); ip != "127.0.0.1" {
		t.Fatalf("stub DNS = %q, want 127.0.0.1", ip)
	}
}

func TestReplayMode(t *testing.T) {
	g := New("world-1", ModeReplay)
	g.RecordReplay("http://shop/health", []byte("OK"))
	allowed, err := g.Check(context.Background(), "tcp", "http://shop/health")
	if err != nil {
		t.Fatal(err)
	}
	if !allowed {
		t.Fatal("replay mode must allow egress")
	}
	resp, ok := g.ReplayResponse("http://shop/health")
	if !ok || string(resp) != "OK" {
		t.Fatalf("replay response = %q (ok=%v), want OK", resp, ok)
	}
}

func TestCheckStrictReturnsErrorOnDeny(t *testing.T) {
	g := New("world-1", ModeDeny)
	err := g.CheckStrict(context.Background(), "tcp", "evil.example.com:443")
	if err == nil {
		t.Fatal("expected ErrNotAllowed for deny mode")
	}
}
