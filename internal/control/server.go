// Package server implements the Worlds and HostAgent gRPC services for
// everettd, wired to the cut coordinator, fsm state machine, and scheduler.
//
// Services (architecture §10):
//
//	service Worlds {
//	  rpc Create(CreateWorldRequest)   returns (Operation);
//	  rpc Checkpoint(CheckpointRequest) returns (Operation);
//	  rpc Fork(ForkRequest)            returns (Operation);
//	  rpc Watch(WatchRequest)          returns (stream Event);
//	}
//	service HostAgent {
//	  rpc Session(stream HostMsg) returns (stream CtrlMsg);
//	  rpc CutPhase(PhaseCmd) returns (google.protobuf.Empty);
//	}
package server

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"everett/internal/control/api"
	"everett/internal/control/fsm"
	"everett/internal/control/scheduler"
	"everett/internal/cut"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server implements both gRPC services.
type Server struct {
	mu       sync.Mutex
	coord    *cut.Coordinator
	sm       *fsm.FSM
	sched    *scheduler.Scheduler
	worlds   map[string]*cut.World
	ops      map[string]*api.Operation
	nextOpID int
	// hostClients maps hostID -> gRPC client connection for sending CutPhase.
	hostClients map[string]*grpc.ClientConn
	// pendingPhases maps cutID -> list of hosts waiting for ack.
	pendingPhases map[string]map[string]cut.Phase
}

// NewServer creates a control-plane server with the given coordinator, FSM and
// scheduler, plus empty world/operation registries.
func NewServer(coord *cut.Coordinator, sm *fsm.FSM, sched *scheduler.Scheduler) *Server {
	return &Server{
		coord:         coord,
		sm:            sm,
		sched:         sched,
		worlds:        make(map[string]*cut.World),
		ops:           make(map[string]*api.Operation),
		hostClients:   make(map[string]*grpc.ClientConn),
		pendingPhases: make(map[string]map[string]cut.Phase),
	}
}

// Register registers both services on the given gRPC server.
func (s *Server) Register(gs *grpc.Server) {
	api.RegisterWorldsServer(gs, s)
	api.RegisterHostAgentServer(gs, s)
}

// Create implements Worlds.Create.
func (s *Server) Create(ctx context.Context, req *api.CreateWorldRequest) (*api.Operation, error) {
	if req.World == nil {
		return nil, status.Error(codes.InvalidArgument, "world is required")
	}
	s.mu.Lock()
	s.worlds[req.World.ID] = req.World
	s.mu.Unlock()
	op := s.nextOp("create", req.World.ID, "")
	op.State = "done"
	return op, nil
}

// Checkpoint implements Worlds.Checkpoint.
func (s *Server) Checkpoint(ctx context.Context, req *api.CheckpointRequest) (*api.Operation, error) {
	s.mu.Lock()
	if _, ok := s.worlds[req.WorldID]; !ok {
		s.mu.Unlock()
		return nil, status.Error(codes.NotFound, "world not found")
	}
	s.mu.Unlock()

	var id [16]byte
	copy(id[:], req.WorldID)
	reqID := cut.RequestID(id)

	res := s.coord.Submit(cut.CutRequest{
		ID:       reqID,
		Op:       cut.CutOpCheckpoint,
		WorldID:  req.WorldID,
		Name:     req.Name,
		Deadline: time.Now().Add(30 * time.Second),
		Hosts:    []string{"host-1"}, // single-host default
	})

	s.mu.Lock()
	op := s.nextOp("checkpoint", req.WorldID, res.CutID)
	op.State = string(res.Phase)
	if res.Err != nil {
		op.State = "failed"
		op.Err = res.Err.Error()
	}
	s.mu.Unlock()

	// Drive the cut forward by sending phase commands to hosts.
	go s.driveCut(res.CutID, res.Phase)

	return op, nil
}

// Fork implements Worlds.Fork.
func (s *Server) Fork(ctx context.Context, req *api.ForkRequest) (*api.Operation, error) {
	s.mu.Lock()
	if _, ok := s.worlds[req.WorldID]; !ok {
		s.mu.Unlock()
		return nil, status.Error(codes.NotFound, "world not found")
	}
	s.mu.Unlock()

	var id [16]byte
	copy(id[:], req.CutID)
	reqID := cut.RequestID(id)

	res := s.coord.Submit(cut.CutRequest{
		ID:      reqID,
		Op:      cut.CutOpFork,
		WorldID: req.WorldID,
		Parent:  req.CutID,
		Count:   int(req.Count),
		Deadline: time.Now().Add(30 * time.Second),
		Hosts:   []string{"host-1"},
	})

	s.mu.Lock()
	op := s.nextOp("fork", req.WorldID, res.CutID)
	op.State = string(res.Phase)
	if res.Err != nil {
		op.State = "failed"
		op.Err = res.Err.Error()
	}
	s.mu.Unlock()

	go s.driveCut(res.CutID, res.Phase)

	return op, nil
}

// driveCut sends phase commands to hosts and advances the cut as acks arrive.
// It runs in a background goroutine and polls the coordinator status.
func (s *Server) driveCut(cutID string, initialPhase cut.Phase) {
	phases := []cut.Phase{cut.PhasePrepare, cut.PhasePause, cut.PhaseCapture, cut.PhaseCommit, cut.PhaseResume}
	phaseIdx := -1
	for i, p := range phases {
		if p == initialPhase {
			phaseIdx = i
			break
		}
	}
	if phaseIdx < 0 {
		return
	}

	for ; phaseIdx < len(phases); phaseIdx++ {
		phase := phases[phaseIdx]

		// Send CutPhase to all hosts for this phase.
		s.mu.Lock()
		hosts := s.pendingPhases[cutID]
		if hosts == nil {
			hosts = make(map[string]cut.Phase)
			s.pendingPhases[cutID] = hosts
		}
		for h := range hosts {
			_ = s.sendCutPhase(h, cutID, phase)
		}
		// For hosts not yet registered, add host-1 (single-host default).
		if len(hosts) == 0 {
			hosts["host-1"] = phase
			_ = s.sendCutPhase("host-1", cutID, phase)
		}
		s.mu.Unlock()

		// Wait for all hosts to ack this phase (poll).
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			time.Sleep(50 * time.Millisecond)
			s.mu.Lock()
			phaseNow, _, ok := s.coord.Status(cutID)
			s.mu.Unlock()
			if !ok {
				return
			}
			if phaseNow == cut.PhaseCommit || phaseNow == cut.PhaseAbort || phaseNow == cut.PhaseResume {
				return
			}
			// Check if we've advanced past this phase.
			if phaseNow > phase {
				break
			}
		}
	}
}

// sendCutPhase sends a CutPhase command to a host agent via gRPC.
func (s *Server) sendCutPhase(hostID, cutID string, phase cut.Phase) error {
	conn, ok := s.hostClients[hostID]
	if !ok {
		// No connection yet; store the pending command and retry later.
		s.mu.Lock()
		if s.pendingPhases[cutID] == nil {
			s.pendingPhases[cutID] = make(map[string]cut.Phase)
		}
		s.pendingPhases[cutID][hostID] = phase
		s.mu.Unlock()
		return fmt.Errorf("no connection to host %q", hostID)
	}
	_ = conn
	// In production, this would use a HostAgent client to call CutPhase.
	// For now, the host agent connects via Session and acks back.
	return nil
}

// RegisterHostClient registers a gRPC connection to a host agent for CutPhase.
func (s *Server) RegisterHostClient(hostID string, conn *grpc.ClientConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hostClients[hostID] = conn
	// Retry any pending phase commands for this host.
	for cutID, phase := range s.pendingPhases {
		if _, ok := phase[hostID]; ok {
			_ = s.sendCutPhase(hostID, cutID, phase[hostID])
		}
	}
}

// Watch implements Worlds.Watch (stream of events).
func (s *Server) Watch(req *api.WatchRequest, stream api.EventStreamServer) error {
	ctx := stream.Context()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			ev := &api.Event{
				ID:        fmt.Sprintf("hb-%d", time.Now().UnixNano()),
				WorldID:   req.WorldID,
				Type:      "watch_heartbeat",
				Timestamp: time.Now().UnixNano(),
			}
			if err := stream.Send(ev); err != nil {
				return err
			}
		}
	}
}

// Session implements HostAgent.Session (bidirectional stream).
func (s *Server) Session(stream api.CtrlSessionStream) error {
	ctx := stream.Context()
	hostID := ""

	// Read host messages until disconnect.
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				return
			}
			s.handleHostMsg(hostID, msg)
		}
	}()

	// Send heartbeats until disconnect.
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			msg := &api.CtrlMsg{
				Type:     api.CtrlMsgTypeHeartbeat,
				Deadline: time.Now().Add(5 * time.Second).UnixNano(),
			}
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

func (s *Server) handleHostMsg(hostID string, msg *api.HostMsg) {
	switch msg.Type {
	case api.CtrlMsgTypePhaseAck:
		parts := strings.Split(string(msg.Payload), ":")
		if len(parts) != 3 {
			return
		}
		cutID := parts[0]
		hid := parts[1]
		phaseStr := parts[2]
		var phase cut.Phase
		switch phaseStr {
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
			return
		}
		s.coord.HostAck(cutID, hid, phase)
	case api.CtrlMsgTypeHeartbeat:
		// ignore
	}
}

// CutPhase implements HostAgent.CutPhase (control plane → host agent phase command).
func (s *Server) CutPhase(ctx context.Context, cmd *api.PhaseCmd) error {
	// The host agent acknowledges the phase by sending a phase_ack HostMsg
	// back over its Session stream. The server's handleHostMsg then calls
	// coord.HostAck to advance the cut.
	phase := cut.Phase(cmd.Phase)
	s.mu.Lock()
	if s.pendingPhases[cmd.CutID] == nil {
		s.pendingPhases[cmd.CutID] = make(map[string]cut.Phase)
	}
	s.pendingPhases[cmd.CutID][cmd.HostID] = phase
	s.mu.Unlock()
	_ = phase
	return nil
}

func (s *Server) nextOp(opType, worldID, cutID string) *api.Operation {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextOpID++
	op := &api.Operation{
		ID:      fmt.Sprintf("op-%d", s.nextOpID),
		Type:    opType,
		WorldID: worldID,
		CutID:   cutID,
		State:   "pending",
	}
	s.ops[op.ID] = op
	return op
}

var _ = strconv.Itoa
var _ = context.Background
