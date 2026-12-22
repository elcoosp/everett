package netfabric

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestSwitchBandwidthPaces checks that the token bucket paces a single large
// frame to the configured rate: 100000 bytes at 2,000,000 B/s must take at
// least ~45ms (the exact budget is 50ms) and still deliver exactly once.
func TestSwitchBandwidthPaces(t *testing.T) {
	s := NewSwitch("world-1")
	chA := make(chan Frame, 16)
	chB := make(chan Frame, 16)
	s.Attach("tap-a", chA)
	s.Attach("tap-b", chB)
	s.SetFault(Fault{Bandwidth: 2_000_000, Seed: 1})

	payload := make([]byte, 100_000)
	for i := range payload {
		payload[i] = byte(i)
	}
	f := Frame{World: "world-1", Payload: payload}

	start := time.Now()
	if err := s.Deliver("tap-a", f); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	elapsed := time.Since(start)

	if elapsed < 45*time.Millisecond {
		t.Errorf("delivered %s, want >= 45ms for 100000B @ 2MB/s", elapsed)
	}

	// Only tap-b is a destination; it must have received the frame exactly once.
	select {
	case got := <-chB:
		if len(got.Payload) != len(payload) {
			t.Errorf("payload length = %d, want %d", len(got.Payload), len(payload))
		}
	default:
		t.Error("expected frame on tap-b")
	}
	select {
	case <-chB:
		t.Error("frame delivered more than once")
	default:
	}

	stats := s.Stats()
	if stats.Sent != 1 || stats.Delivered != 1 || stats.Dropped != 0 || stats.Gated != 0 {
		t.Errorf("stats = %+v, want 1 delivered, 0 dropped, 0 gated", stats)
	}
}

type tortureMode struct {
	name     string
	fault    Fault
	gatePort string
}

// TestTortureDeliveryConservation runs 1000 iterations per fault mode through a
// 3-port switch and asserts the per-destination accounting invariant
// Sent == Delivered + Dropped + Gated on every iteration, that every frame
// received is a distinct sequence number, and that gated ports stay empty.
func TestTortureDeliveryConservation(t *testing.T) {
	modes := []tortureMode{
		{name: "clean"},
		{name: "loss-0.2", fault: Fault{Loss: 0.2, Seed: 7}},
		{name: "partition", fault: Fault{Partition: true, Seed: 7}},
		{name: "gate-tap-1", gatePort: "tap-1", fault: Fault{Seed: 7}},
		{name: "loss-delay", fault: Fault{Loss: 0.1, Delay: 100 * time.Microsecond, Seed: 7}},
	}

	const iterations = 1000
	const framesPerIter = 16

	for _, m := range modes {
		for iter := 0; iter < iterations; iter++ {
			s := NewSeededSwitch("world-1", int64(iter)+1)
			ports := []string{"tap-0", "tap-1", "tap-2"}
			chans := make(map[string]chan Frame, len(ports))
			for _, p := range ports {
				chans[p] = make(chan Frame, framesPerIter*4)
				s.Attach(p, chans[p])
			}
			s.SetFault(m.fault)

			if m.gatePort != "" {
				s.Gate(m.gatePort, true)
			}

			type received struct {
				port string
				seq  uint32
			}
			got := make(map[string][]received, len(ports))
			var gotMu sync.Mutex

			// Sender goroutine: frames never return to tap-0, so feed the
			// switch from the test goroutine directly below.
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for seq := uint32(0); seq < framesPerIter; seq++ {
					f := Frame{
						World:   "world-1",
						SrcMAC:  MAC{byte(seq >> 24), byte(seq >> 16), byte(seq >> 8), byte(seq)},
						DstMAC:  MAC{0xde, 0xad, 0xbe, 0xef, 0x00, 0x01},
						EType:   0x0800,
						Payload: []byte(fmt.Sprintf("seq-%d", seq)),
					}
					if err := s.Deliver("tap-0", f); err != nil {
						t.Errorf("iter %d seq %d: Deliver: %v", iter, seq, err)
						return
					}
				}
			}()
			// Drain channels in the background while sending.
			var drainWG sync.WaitGroup
			for _, p := range ports {
				drainWG.Add(1)
				go func(port string) {
					defer drainWG.Done()
					for f := range chans[port] {
						gotMu.Lock()
						got[port] = append(got[port], received{port: port, seq: seqOf(f)})
						gotMu.Unlock()
					}
				}(p)
			}

			wg.Wait()
			for _, p := range ports {
				close(chans[p])
			}
			drainWG.Wait()

			stats := s.Stats()
			if stats.Sent != stats.Delivered+stats.Dropped+stats.Gated {
				t.Fatalf("iter %d (%s): invariant violated: %+v", iter, m.name, stats)
			}

			// Every received frame must be a distinct sequence number per port
			// (the same frame legitimately appears on every destination port).
			for _, p := range ports {
				seen := make(map[uint32]bool, framesPerIter)
				for _, r := range got[p] {
					if seen[r.seq] {
						t.Fatalf("iter %d (%s): duplicate seq %d on %s", iter, m.name, r.seq, p)
					}
					seen[r.seq] = true
				}
			}

			// Received count equals delivered count on each port (the switch
			// either places the frame on the channel or counts it dropped).
			if len(got[m.gatePort]) != 0 && m.gatePort != "" {
				t.Fatalf("iter %d (%s): gated port %s received %d frames",
					iter, m.name, m.gatePort, len(got[m.gatePort]))
			}

			switch m.name {
			case "clean":
				want := framesPerIter * (len(ports) - 1)
				if stats.Sent != uint64(want) || stats.Delivered != uint64(want) || stats.Dropped != 0 || stats.Gated != 0 {
					t.Fatalf("iter %d (%s): clean counts = %+v, want sent=delivered=%d dropped=0 gated=0",
						iter, m.name, stats, want)
				}
			case "partition":
				if stats.Sent != uint64(framesPerIter*(len(ports)-1)) || stats.Delivered != 0 || stats.Dropped != stats.Sent {
					t.Fatalf("iter %d (%s): partition counts = %+v", iter, m.name, stats)
				}
			case "gate-tap-1":
				wantSent := framesPerIter * (len(ports) - 1)
				if stats.Sent != uint64(wantSent) || stats.Gated != framesPerIter || stats.Delivered != framesPerIter || stats.Dropped != 0 {
					t.Fatalf("iter %d (%s): gate counts = %+v, want sent=%d gated=%d delivered=%d",
						iter, m.name, stats, wantSent, framesPerIter, framesPerIter)
				}
			}
			// For lossy modes, received on every non-gated port must equal Delivered.
			deliveredOnPorts := 0
			for _, p := range ports {
				if p == m.gatePort {
					continue
				}
				deliveredOnPorts += len(got[p])
			}
			if uint64(deliveredOnPorts) != stats.Delivered {
				t.Fatalf("iter %d (%s): received %d frames but Delivered = %d",
					iter, m.name, deliveredOnPorts, stats.Delivered)
			}
		}
	}
}

// seqOf extracts the sequence number from a frame payload of the form "seq-N".
func seqOf(f Frame) uint32 {
	var seq uint32
	if _, err := fmt.Sscanf(string(f.Payload), "seq-%d", &seq); err != nil {
		return ^uint32(0)
	}
	return seq
}
