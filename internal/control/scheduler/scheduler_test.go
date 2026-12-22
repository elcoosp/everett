package scheduler

import (
	"testing"
)

func TestPlacePrefersFreeRAMAndFits(t *testing.T) {
	s := NewScheduler()
	s.Register(Host{ID: "h1", RAMMB: 1024, FreeRAM: 200, CPUs: 4})
	s.Register(Host{ID: "h2", RAMMB: 1024, FreeRAM: 800, CPUs: 8})

	placement, err := s.Place(World{ID: "w1", TotalRAMMB: 512, VMCount: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(placement) != 2 {
		t.Fatalf("expected 2 VMs placed, got %d", len(placement))
	}
	for _, host := range placement {
		if host != "h2" {
			t.Fatalf("expected placement on h2 (more free RAM), got %s", host)
		}
	}
}

func TestPlaceRejectsWhenNoHostFits(t *testing.T) {
	s := NewScheduler()
	s.Register(Host{ID: "h1", RAMMB: 1024, FreeRAM: 100, CPUs: 4})

	_, err := s.Place(World{ID: "w1", TotalRAMMB: 512, VMCount: 1})
	if err == nil {
		t.Fatal("expected error when no host fits")
	}
}
