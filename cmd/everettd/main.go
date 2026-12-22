// Package main is the everettd control plane daemon.
//
// It runs the Raft-based control plane (3 replicas) that owns worlds, cuts,
// leases, placement and GC.
//
// gRPC services (see docs/architecture.md §10) are wired in M4:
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
	"os"
	"os/signal"
	"syscall"

	"everett/internal/control/fsm"
	"everett/internal/control/scheduler"
)

var (
	listenAddr = flag.String("listen", "127.0.0.1:50051", "control plane listen address (grpc in M4)")
	nodeID     = flag.Uint("node-id", 1, "raft node id (unique per replica)")
	dataDir    = flag.String("data-dir", "/var/lib/everettd", "raft + pebble data directory")
)

func main() {
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("everettd starting node-id=%d listen=%s (grpc wired in M4)", *nodeID, *listenAddr)

	// State machine + scheduler (M4).
	_ = fsm.NewFSM(&noopStateMachine{})
	_ = scheduler.NewScheduler()

	_ = ctx
	_ = os.Args
	<-ctx.Done()
	log.Println("everettd stopped")
}

type noopStateMachine struct{}

func (n *noopStateMachine) Apply(cmd fsm.Command) fsm.ApplyResult {
	return fsm.ApplyResult{ID: cmd.ID, Op: cmd.Op, WorldID: cmd.WorldID}
}
func (n *noopStateMachine) Snapshot() fsm.Snapshot     { return nil }
func (n *noopStateMachine) Restore(fsm.Snapshot) error { return nil }
