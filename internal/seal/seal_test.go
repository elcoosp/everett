package seal

import (
	"context"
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

func TestStubModeAllows(t *testing.T) {
	g := New("world-1", ModeStub)
	allowed, err := g.Check(context.Background(), "tcp", "anything.example.com:80")
	if err != nil {
		t.Fatal(err)
	}
	if !allowed {
		t.Fatal("stub mode must allow egress (declarative fakes)")
	}
}
