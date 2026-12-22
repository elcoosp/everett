package seal

import (
	"context"
	"testing"
)

func TestGatewayDenyMode(t *testing.T) {
	g := New("world-1", ModeDeny)
	allowed, err := g.Check(context.Background(), "tcp", "example.com:443")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if allowed {
		t.Error("deny mode should not allow egress")
	}
	logs := g.Log()
	if len(logs) != 1 || logs[0].Allowed {
		t.Error("deny mode should log denied attempt")
	}
}

func TestGatewayAllowMode(t *testing.T) {
	g := New("world-1", ModeAllow)
	g.AddRule(Rule{Hosts: []string{"example.com"}})

	allowed, err := g.Check(context.Background(), "tcp", "example.com:443")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if !allowed {
		t.Error("allow mode should allow allowlisted host")
	}

	allowed, err = g.Check(context.Background(), "tcp", "evil.com:443")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if allowed {
		t.Error("allow mode should not allow non-allowlisted host")
	}
}

func TestGatewayStubMode(t *testing.T) {
	g := New("world-1", ModeStub)
	allowed, err := g.Check(context.Background(), "tcp", "any.com:443")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if !allowed {
		t.Error("stub mode should allow all egress")
	}
}

func TestGatewayReplayMode(t *testing.T) {
	g := New("world-1", ModeReplay)
	g.RecordReplay("key1", []byte("response1"))

	allowed, err := g.Check(context.Background(), "tcp", "key1")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if !allowed {
		t.Error("replay mode should allow replayed key")
	}

	resp, ok := g.ReplayResponse("key1")
	if !ok || string(resp) != "response1" {
		t.Error("ReplayResponse returned wrong data")
	}

	resp, ok = g.ReplayResponse("key2")
	if ok || resp != nil {
		t.Error("ReplayResponse should return nil for unknown key")
	}
}

func TestGatewayDNSStub(t *testing.T) {
	g := New("world-1", ModeStub)
	g.AddStubDNS("example.com", "10.0.0.1")

	ip := g.StubDNS("example.com")
	if ip != "10.0.0.1" {
		t.Errorf("StubDNS = %q, want 10.0.0.1", ip)
	}

	if g.StubDNS("unknown.com") != "" {
		t.Error("StubDNS should return empty for unknown name")
	}

	ip, ok := g.ResolveDNS("example.com")
	if !ok || ip != "10.0.0.1" {
		t.Errorf("ResolveDNS = %q, %v, want 10.0.0.1, true", ip, ok)
	}

	_, ok = g.ResolveDNS("unknown.com")
	if ok {
		t.Error("ResolveDNS should return false for unknown name")
	}

	if g.DNSStubCount() != 1 {
		t.Errorf("DNSStubCount = %d, want 1", g.DNSStubCount())
	}
}

func TestGatewayRecordReplay(t *testing.T) {
	g := New("world-1", ModeReplay)
	g.RecordReplay("key1", []byte("response1"))
	g.RecordReplay("key2", []byte("response2"))

	resp, ok := g.ReplayHTTP("key1")
	if !ok || string(resp) != "response1" {
		t.Errorf("ReplayHTTP = %q, %v, want response1, true", string(resp), ok)
	}

	resp, ok = g.ReplayHTTP("key2")
	if !ok || string(resp) != "response2" {
		t.Errorf("ReplayHTTP = %q, %v, want response2, true", string(resp), ok)
	}

	g.RecordHTTP("key3", []byte("response3"))
	resp, ok = g.ReplayHTTP("key3")
	if !ok || string(resp) != "response3" {
		t.Errorf("ReplayHTTP after RecordHTTP = %q, %v, want response3, true", string(resp), ok)
	}
}

func TestGatewayCheckStrict(t *testing.T) {
	g := New("world-1", ModeDeny)
	err := g.CheckStrict(context.Background(), "tcp", "example.com:443")
	if err == nil {
		t.Error("CheckStrict should return error for denied egress")
	}

	g2 := New("world-2", ModeAllow)
	g2.AddRule(Rule{Hosts: []string{"example.com"}})
	err = g2.CheckStrict(context.Background(), "tcp", "example.com:443")
	if err != nil {
		t.Fatalf("CheckStrict: %v", err)
	}
}

func TestGatewayLogCopy(t *testing.T) {
	g := New("world-1", ModeDeny)
	g.Check(context.Background(), "tcp", "a.com:443")
	g.Check(context.Background(), "tcp", "b.com:443")

	logs := g.Log()
	if len(logs) != 2 {
		t.Errorf("Log() = %d entries, want 2", len(logs))
	}
	// Mutating the returned slice should not affect internal log.
	logs[0].Allowed = true
	logs2 := g.Log()
	if logs2[0].Allowed {
		t.Error("Log() should return a copy")
	}
}
