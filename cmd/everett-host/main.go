// Package main is the everett-host agent daemon.
//
// One host agent runs per KVM host and drives the vmm driver, pager, blockd,
// netfabric and sealgw for the VMs placed on that host.
//
// Host-side cut participant state machine (docs/architecture.md §4, §10).
package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"path/filepath"
	"syscall"

	"everett/internal/cut"
	"everett/internal/vmm"
)

var (
	listenAddr = flag.String("listen", "127.0.0.1:50052", "host agent listen address (grpc wired in M4)")
	control    = flag.String("control", "127.0.0.1:50051", "control plane address")
	socketDir  = flag.String("socket-dir", "/run/everett", "Firecracker control socket directory")
	worldID    = flag.String("world", "", "world this host agent participates in")
	hostID     = flag.String("host-id", "", "host identifier (default: socket-dir)")
)

func main() {
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	id := *hostID
	if id == "" {
		id = *socketDir
	}
	log.Printf("everett-host starting listen=%s control=%s world=%q host=%q",
		*listenAddr, *control, *worldID, id)

	// Participant for this host in the consistent-cut protocol.
	participant := cut.NewParticipant(id, *worldID)
	_ = participant

	// vmm driver handle per VM (configured via control-plane placement).
	_ = vmm.NewMachine(vmm.MachineConfig{ID: "example-vm"}, filepath.Join(*socketDir, "example.sock"))

	// Block overlay, pager, netfabric, sealgw wired here once guest access
	// is available (M0/M1 guest spikes).

	<-ctx.Done()
	log.Println("everett-host stopped")
}

var _ = context.Background
