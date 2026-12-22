package netfabric

import (
	"testing"
	"time"
)

func TestSwitchWorldIsolation(t *testing.T) {
	s := NewSwitch("world-a")
	ch1 := make(chan Frame, 4)
	ch2 := make(chan Frame, 4)
	s.Attach("vm1", ch1)
	s.Attach("vm2", ch2)

	err := s.Deliver("vm1", Frame{World: "world-a", SrcMAC: MAC{1}, DstMAC: MAC{2}, Payload: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case f := <-ch2:
		if f.World != "world-a" {
			t.Fatal("wrong world delivered")
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("frame not forwarded within switch")
	}

	// Frame from a different world must error (world mismatch).
	err = s.Deliver("vm1", Frame{World: "world-b", SrcMAC: MAC{1}, DstMAC: MAC{2}, Payload: []byte("hi")})
	if err == nil {
		t.Fatal("expected world mismatch error")
	}
}
