// Package main is the everett-host agent daemon.
//
// One host agent runs per KVM host and drives the vmm driver, pager, blockd,
// netfabric and sealgw for the VMs placed on that host.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"everett/internal/vmm"
)

var (
	listenAddr = flag.String("listen", "127.0.0.1:50052", "host agent gRPC listen address (wired in M4)")
	control    = flag.String("control", "127.0.0.1:50051", "control plane address")
	socketDir  = flag.String("socket-dir", "/run/everett", "Firecracker control socket directory")
)

func main() {
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("everett-host starting listen=%s control=%s", *listenAddr, *control)

	// vmm driver, pager, blockd, netfabric, sealgw (wired M1-M4).
	_ = vmm.NewMachine(vmm.MachineConfig{ID: "example"}, "")

	_ = ctx
	_ = os.Args
	<-ctx.Done()
	log.Println("everett-host stopped")
}
