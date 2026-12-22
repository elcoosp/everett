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
	"fmt"
	"log"
	"net"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"

	"everett/internal/control/api"
	"everett/internal/cut"
	"everett/internal/vmm"
	"google.golang.org/grpc"
)

var (
	listenAddr = flag.String("listen", "127.0.0.1:50052", "host agent listen address (grpc)")
	control    = flag.String("control", "127.0.0.1:50051", "control plane address")
	socketDir  = flag.String("socket-dir", "/run/everett", "Firecracker control socket directory")
	worldID    = flag.String("world", "", "world this host agent participates in")
	hostID     = flag.String("host-id", "", "host identifier (default: socket-dir)")
)

// hostAgent implements the HostAgent gRPC service: bidirectional session
// between control plane and this host.
type hostAgent struct {
	mu          sync.Mutex
	participant *cut.Participant
	hostID      string
}

// Session handles a bidirectional gRPC stream with the control plane.
func (h *hostAgent) Session(stream api.CtrlSessionStream) error {
	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		// Block waiting for control-plane messages; respond with phase acks.
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		_ = msg
	}
}

// CutPhase implements HostAgent.CutPhase (control plane → host agent phase command).
func (h *hostAgent) CutPhase(ctx context.Context, cmd *api.PhaseCmd) error {
	var phase cut.Phase
	switch cmd.Phase {
	case "PREPARE":
		phase = cut.PhasePrepare
	case "PAUSE":
		phase = cut.PhasePause
	case "CAPTURE":
		phase = cut.PhaseCapture
	case "COMMIT":
		phase = cut.PhaseCommit
	case "RESUME":
		phase = cut.PhaseResume
	case "ABORT":
		phase = cut.PhaseAbort
	default:
		return fmt.Errorf("unknown phase %q", cmd.Phase)
	}
	return h.participant.EnterPhase(cmd.CutID, phase)
}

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

	// vmm driver handle per VM (configured via control-plane placement).
	_ = vmm.NewMachine(vmm.MachineConfig{ID: "example-vm"}, filepath.Join(*socketDir, "example.sock"))

	// gRPC server for HostAgent service.
	ha := &hostAgent{
		participant: participant,
		hostID:      id,
	}
	lis, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatalf("everett-host: listen %s: %v", *listenAddr, err)
	}
	gs := grpc.NewServer()
	api.RegisterHostAgentServer(gs, ha)

	go func() {
		<-ctx.Done()
		gs.GracefulStop()
	}()

	log.Printf("everett-host gRPC listening on %s", *listenAddr)
	if err := gs.Serve(lis); err != nil && err != context.Canceled {
		log.Fatalf("everett-host: serve: %v", err)
	}

	log.Println("everett-host stopped")
}

var _ = context.Background
var _ = filepath.Join
