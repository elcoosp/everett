// Package main is the everettd control plane daemon.
//
// It runs the Raft-based control plane (3 replicas) that owns worlds, cuts,
// leases, placement and GC.
//
// gRPC services (see docs/architecture.md §10):
//
//	service Worlds {
//	  rpc Create(CreateWorldRequest)   returns (Operation);
//	  rpc Checkpoint(CheckpointRequest) returns (Operation);
//	  rpc Fork(ForkRequest)            returns (Operation);
//	  rpc Watch(WatchRequest)          returns (stream Event);
//	}
//	service HostAgent {
//	  rpc Session(stream HostMsg) returns (stream CtrlMsg);
//	}
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os/signal"
	"syscall"

	"everett/internal/control"
	"everett/internal/control/fsm"
	"everett/internal/control/scheduler"
	"everett/internal/cut"
	"google.golang.org/grpc"
)

var (
	listenAddr = flag.String("listen", "127.0.0.1:50051", "control plane listen address (grpc)")
	nodeID     = flag.Uint("node-id", 1, "raft node id (unique per replica)")
	dataDir    = flag.String("data-dir", "/var/lib/everettd", "raft + pebble data directory")
)

func main() {
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("everettd starting node-id=%d listen=%s", *nodeID, *listenAddr)

	// State machine + scheduler + cut coordinator.
	sm := fsm.NewFSM(&noopStateMachine{})
	_ = sm
	sched := scheduler.NewScheduler()
	coord := cut.NewCoordinator()

	// gRPC server with Worlds + HostAgent services.
	srv := server.NewServer(coord, sm, sched)

	lis, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatalf("everettd: listen %s: %v", *listenAddr, err)
	}
	gs := grpc.NewServer()
	srv.Register(gs)

	go func() {
		<-ctx.Done()
		gs.GracefulStop()
	}()

	log.Printf("everettd gRPC listening on %s", *listenAddr)
	if err := gs.Serve(lis); err != nil && err != context.Canceled {
		log.Fatalf("everettd: serve: %v", err)
	}

	log.Println("everettd stopped")
}

type noopStateMachine struct{}

func (n *noopStateMachine) Apply(cmd fsm.Command) fsm.ApplyResult {
	return fsm.ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID}
}
func (n *noopStateMachine) Snapshot() fsm.Snapshot     { return nil }
func (n *noopStateMachine) Restore(fsm.Snapshot) error { return nil }
