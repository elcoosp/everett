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

func TestSwitchDeliveryGating(t *testing.T) {
	s := NewSwitch("world-a")
	ch1 := make(chan Frame, 4)
	ch2 := make(chan Frame, 4)
	s.Attach("vm1", ch1)
	s.Attach("vm2", ch2)

	// Gate vm2 -> delivery to vm2 should be dropped.
	s.Gate("vm2", true)
	if !s.IsGated("vm2") {
		t.Fatal("vm2 should be gated")
	}

	err := s.Deliver("vm1", Frame{World: "world-a", SrcMAC: MAC{1}, DstMAC: MAC{2}, Payload: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch2:
		t.Fatal("gated port should not receive frames")
	case <-time.After(50 * time.Millisecond):
		// expected: dropped due to gate
	}

	// Ungate -> delivery resumes.
	s.Gate("vm2", false)
	if s.IsGated("vm2") {
		t.Fatal("vm2 should not be gated after ungate")
	}

	err = s.Deliver("vm1", Frame{World: "world-a", SrcMAC: MAC{1}, DstMAC: MAC{2}, Payload: []byte("hi2")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case f := <-ch2:
		if string(f.Payload) != "hi2" {
			t.Fatalf("got %q, want hi2", f.Payload)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("frame not forwarded after ungate")
	}
}

func TestSwitchPartitionFault(t *testing.T) {
	s := NewSeededSwitch("world-a", 42)
	ch1 := make(chan Frame, 4)
	ch2 := make(chan Frame, 4)
	s.Attach("vm1", ch1)
	s.Attach("vm2", ch2)

	s.SetFault(Fault{Partition: true, Seed: 42})

	err := s.Deliver("vm1", Frame{World: "world-a", SrcMAC: MAC{1}, DstMAC: MAC{2}, Payload: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch2:
		t.Fatal("partition should drop all frames")
	case <-time.After(50 * time.Millisecond):
		// expected
	}
}

func TestSwitchLossFault(t *testing.T) {
	s := NewSeededSwitch("world-a", 7)
	ch2 := make(chan Frame, 4)
	s.Attach("vm1", make(chan Frame, 4))
	s.Attach("vm2", ch2)

	// 100% loss -> all frames dropped.
	s.SetFault(Fault{Loss: 1.0, Seed: 7})
	err := s.Deliver("vm1", Frame{World: "world-a", SrcMAC: MAC{1}, DstMAC: MAC{2}, Payload: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch2:
		t.Fatal("100% loss should drop frame")
	case <-time.After(50 * time.Millisecond):
		// expected
	}

	// 0% loss -> frame delivered.
	s.SetFault(Fault{Loss: 0.0, Seed: 7})
	err = s.Deliver("vm1", Frame{World: "world-a", SrcMAC: MAC{1}, DstMAC: MAC{2}, Payload: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case f := <-ch2:
		if string(f.Payload) != "hi" {
			t.Fatalf("got %q, want hi", f.Payload)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("frame not forwarded with 0% loss")
	}
}

func TestSwitchDelayFault(t *testing.T) {
	s := NewSeededSwitch("world-a", 9)
	ch2 := make(chan Frame, 4)
	s.Attach("vm1", make(chan Frame, 4))
	s.Attach("vm2", ch2)

	s.SetFault(Fault{Delay: 100 * time.Millisecond, Seed: 9})

	start := time.Now()
	err := s.Deliver("vm1", Frame{World: "world-a", SrcMAC: MAC{1}, DstMAC: MAC{2}, Payload: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed < 90*time.Millisecond {
		t.Fatalf("delay fault not applied: elapsed %v", elapsed)
	}
	select {
	case f := <-ch2:
		if string(f.Payload) != "hi" {
			t.Fatalf("got %q, want hi", f.Payload)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("frame not forwarded after delay")
	}
}
