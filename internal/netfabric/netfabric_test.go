package netfabric

import (
	"testing"
)

func TestSwitchAttachDeliver(t *testing.T) {
	s := NewSwitch("world-1")
	chA := make(chan Frame, 10)
	chB := make(chan Frame, 10)
	s.Attach("tap-a", chA)
	s.Attach("tap-b", chB)

	f := Frame{
		World:   "world-1",
		SrcMAC:  MAC{0x00, 0x01, 0x02, 0x03, 0x04, 0x05},
		DstMAC:  MAC{0x00, 0x01, 0x02, 0x03, 0x04, 0x06},
		EType:   0x0800,
		Payload: []byte("hello"),
	}

	if err := s.Deliver("tap-a", f); err != nil {
		t.Fatalf("Deliver: %v", err)
	}

	// Source port (tap-a) should not receive its own frame.
	select {
	case <-chA:
		t.Error("source port should not receive its own frame")
	default:
	}
	// tap-b should receive the frame.
	select {
	case got := <-chB:
		if got.World != f.World {
			t.Errorf("World = %q, want %q", got.World, f.World)
		}
		if string(got.Payload) != string(f.Payload) {
			t.Errorf("Payload = %q, want %q", string(got.Payload), string(f.Payload))
		}
	default:
		t.Error("expected frame on tap-b channel")
	}
}

func TestSwitchGate(t *testing.T) {
	s := NewSwitch("world-1")
	chA := make(chan Frame, 10)
	chB := make(chan Frame, 10)
	s.Attach("tap-a", chA)
	s.Attach("tap-b", chB)

	s.Gate("tap-b", true)
	if !s.IsGated("tap-b") {
		t.Error("expected gate to be true")
	}

	f := Frame{World: "world-1", Payload: []byte("gated")}
	if err := s.Deliver("tap-a", f); err != nil {
		t.Fatalf("Deliver: %v", err)
	}

	// tap-a should receive the frame.
	select {
	case <-chA:
		t.Error("tap-a should not receive its own frame (sent from tap-a)")
	default:
	}
	// tap-b is gated, should not receive.
	select {
	case <-chB:
		t.Error("expected no frame on gated port tap-b")
	default:
	}
}

func TestSwitchWorldMismatch(t *testing.T) {
	s := NewSwitch("world-1")
	ch := make(chan Frame, 10)
	s.Attach("tap-a", ch)

	f := Frame{World: "world-2", Payload: []byte("wrong world")}
	if err := s.Deliver("tap-a", f); err == nil {
		t.Error("expected world mismatch error")
	}
}

func TestSwitchFaultLoss(t *testing.T) {
	s := NewSeededSwitch("world-1", 42)
	chA := make(chan Frame, 10)
	chB := make(chan Frame, 10)
	s.Attach("tap-a", chA)
	s.Attach("tap-b", chB)

	// 100% loss: all frames dropped.
	s.SetFault(Fault{Loss: 1.0, Seed: 42})
	f := Frame{World: "world-1", Payload: []byte("loss test")}
	if err := s.Deliver("tap-a", f); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	// tap-b should not receive any frame.
	select {
	case <-chB:
		t.Error("expected no frame with 100% loss")
	default:
	}

	stats := s.Stats()
	if stats.DropCnt == 0 {
		t.Error("expected drop count > 0 with 100% loss")
	}
}

func TestSwitchPartition(t *testing.T) {
	s := NewSwitch("world-1")
	ch := make(chan Frame, 10)
	s.Attach("tap-a", ch)

	s.SetFault(Fault{Partition: true})
	f := Frame{World: "world-1", Payload: []byte("partition")}
	if err := s.Deliver("tap-a", f); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	select {
	case <-ch:
		t.Error("expected no frame with partition fault")
	default:
	}
}

func TestTunnelRegisterInject(t *testing.T) {
	tun := NewTunnel("127.0.0.1:0", "127.0.0.1:0")
	ch := make(chan Frame, 10)
	tun.Register("world-1", ch)

	f := Frame{World: "world-1", Payload: []byte("tunnel")}
	if err := tun.Inject("world-1", f); err != nil {
		t.Fatalf("Inject: %v", err)
	}

	select {
	case got := <-ch:
		if string(got.Payload) != "tunnel" {
			t.Errorf("Payload = %q, want tunnel", string(got.Payload))
		}
	default:
		t.Error("expected frame on tunnel channel")
	}

	// Unknown world should error.
	if err := tun.Inject("world-2", f); err == nil {
		t.Error("expected error for unknown world")
	}
}

func TestNetns(t *testing.T) {
	ns := NewNetns("ns-1", "world-1")
	if ns.Name != "ns-1" || ns.World != "world-1" || ns.Switch == nil {
		t.Error("Netns fields not set correctly")
	}
	if ns.Switch.world != "world-1" {
		t.Errorf("switch world = %q, want world-1", ns.Switch.world)
	}
}
