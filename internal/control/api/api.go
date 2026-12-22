// Package api defines the control-plane wire types shared by the Worlds and
// HostAgent gRPC services (architecture §10). Hand-written protobuf-equivalent
// types with proto.Message support; protoc regeneration can replace these later.
package api

import (
	"context"
	"everett/internal/cut"
	"google.golang.org/grpc"
)

// ---- proto.Message boilerplate for hand-written types ----

func (m *CreateWorldRequest) Reset()         {}
func (m *CreateWorldRequest) String() string { return "" }
func (m *CreateWorldRequest) ProtoMessage()  {}

func (m *CheckpointRequest) Reset()         {}
func (m *CheckpointRequest) String() string { return "" }
func (m *CheckpointRequest) ProtoMessage()  {}

func (m *ForkRequest) Reset()         {}
func (m *ForkRequest) String() string { return "" }
func (m *ForkRequest) ProtoMessage()  {}

func (m *WatchRequest) Reset()         {}
func (m *WatchRequest) String() string { return "" }
func (m *WatchRequest) ProtoMessage()  {}

func (m *Operation) Reset()         {}
func (m *Operation) String() string { return "" }
func (m *Operation) ProtoMessage()  {}

func (m *Event) Reset()         {}
func (m *Event) String() string { return "" }
func (m *Event) ProtoMessage()  {}

func (m *HostMsg) Reset()         {}
func (m *HostMsg) String() string { return "" }
func (m *HostMsg) ProtoMessage()  {}

func (m *CtrlMsg) Reset()         {}
func (m *CtrlMsg) String() string { return "" }
func (m *CtrlMsg) ProtoMessage()  {}

func (m *PhaseCmd) Reset()         {}
func (m *PhaseCmd) String() string { return "" }
func (m *PhaseCmd) ProtoMessage()  {}

// ---- wire types ----

// CreateWorldRequest creates a new world.
type CreateWorldRequest struct {
	World *cut.World `protobuf:"bytes,1,opt,name=world"`
}

// CheckpointRequest checkpoints a world.
type CheckpointRequest struct {
	WorldID string `protobuf:"bytes,1,opt,name=world_id"`
	Name    string `protobuf:"bytes,2,opt,name=name"`
}

// ForkRequest forks from a checkpoint.
type ForkRequest struct {
	WorldID string `protobuf:"bytes,1,opt,name=world_id"`
	CutID   string `protobuf:"bytes,2,opt,name=cut_id"`
	Count   int32  `protobuf:"varint,3,opt,name=count"`
}

// WatchRequest watches world events.
type WatchRequest struct {
	WorldID string `protobuf:"bytes,1,opt,name=world_id"`
}

// Operation is an async operation result.
type Operation struct {
	ID      string `protobuf:"bytes,1,opt,name=id"`
	Type    string `protobuf:"bytes,2,opt,name=type"`
	WorldID string `protobuf:"bytes,3,opt,name=world_id"`
	CutID   string `protobuf:"bytes,4,opt,name=cut_id"`
	State   string `protobuf:"bytes,5,opt,name=state"`
	Err     string `protobuf:"bytes,6,opt,name=err"`
}

// Event is a watch event.
type Event struct {
	ID        string `protobuf:"bytes,1,opt,name=id"`
	WorldID   string `protobuf:"bytes,2,opt,name=world_id"`
	Type      string `protobuf:"bytes,3,opt,name=type"`
	Timestamp int64  `protobuf:"varint,4,opt,name=timestamp"`
}

// HostMsg is a message from host agent to control plane.
type HostMsg struct {
	Type     string `protobuf:"bytes,1,opt,name=type"`
	Payload  []byte `protobuf:"bytes,2,opt,name=payload"`
	Deadline int64  `protobuf:"varint,3,opt,name=deadline"`
}

// CtrlMsg is a message from control plane to host agent.
type CtrlMsg struct {
	Type     string `protobuf:"bytes,1,opt,name=type"`
	Payload  []byte `protobuf:"bytes,2,opt,name=payload"`
	Deadline int64  `protobuf:"varint,3,opt,name=deadline"`
}

// PhaseCmd is a cut phase command sent from control plane to a host agent.
type PhaseCmd struct {
	CutID  string `protobuf:"bytes,1,opt,name=cut_id"`
	Phase  string `protobuf:"bytes,2,opt,name=phase"`
	HostID string `protobuf:"bytes,3,opt,name=host_id"`
}

const (
	CtrlMsgTypeHeartbeat = "heartbeat"
	CtrlMsgTypePhaseAck  = "phase_ack"
)

// ---- service interfaces ----

// WorldsServer is the service interface for the Worlds service.
type WorldsServer interface {
	Create(context.Context, *CreateWorldRequest) (*Operation, error)
	Checkpoint(context.Context, *CheckpointRequest) (*Operation, error)
	Fork(context.Context, *ForkRequest) (*Operation, error)
	Watch(*WatchRequest, EventStreamServer) error
}

// EventStreamServer is a server-side streaming server for Watch.
type EventStreamServer interface {
	Send(*Event) error
	Context() context.Context
}

// HostAgentServer is the service interface for the HostAgent service.
type HostAgentServer interface {
	Session(CtrlSessionStream) error
	CutPhase(context.Context, *PhaseCmd) error
}

// CtrlSessionStream is a bidirectional stream between control plane and host agent.
type CtrlSessionStream interface {
	Send(*CtrlMsg) error
	Recv() (*HostMsg, error)
	Context() context.Context
}

// ---- service registration ----

// RegisterWorldsServer registers a WorldsServer on gsr.
func RegisterWorldsServer(gsr *grpc.Server, srv WorldsServer) {
	gsr.RegisterService(&grpc.ServiceDesc{
		ServiceName: "everett.Worlds",
		HandlerType: srv,
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Create",
				Handler: func(srv any, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
					in := new(CreateWorldRequest)
					if err := dec(in); err != nil {
						return nil, err
					}
					return srv.(WorldsServer).Create(ctx, in)
				},
			},
			{
				MethodName: "Checkpoint",
				Handler: func(srv any, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
					in := new(CheckpointRequest)
					if err := dec(in); err != nil {
						return nil, err
					}
					return srv.(WorldsServer).Checkpoint(ctx, in)
				},
			},
			{
				MethodName: "Fork",
				Handler: func(srv any, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
					in := new(ForkRequest)
					if err := dec(in); err != nil {
						return nil, err
					}
					return srv.(WorldsServer).Fork(ctx, in)
				},
			},
		},
		Streams: []grpc.StreamDesc{
			{
				StreamName:    "Watch",
				ServerStreams: true,
				Handler: func(srv any, stream grpc.ServerStream) error {
					in := new(WatchRequest)
					if err := stream.RecvMsg(in); err != nil {
						return err
					}
					return srv.(WorldsServer).Watch(in, &eventStreamServer{ServerStream: stream})
				},
			},
		},
		Metadata: "api",
	}, srv)
}

// RegisterHostAgentServer registers a HostAgentServer on gsr.
func RegisterHostAgentServer(gsr *grpc.Server, srv HostAgentServer) {
	gsr.RegisterService(&grpc.ServiceDesc{
		ServiceName: "everett.HostAgent",
		HandlerType: srv,
		Methods: []grpc.MethodDesc{
			{
				MethodName: "CutPhase",
				Handler: func(srv any, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
					in := new(PhaseCmd)
					if err := dec(in); err != nil {
						return nil, err
					}
					return nil, srv.(HostAgentServer).CutPhase(ctx, in)
				},
			},
		},
		Streams: []grpc.StreamDesc{
			{
				StreamName:    "Session",
				ServerStreams: true,
				ClientStreams: true,
				Handler: func(srv any, stream grpc.ServerStream) error {
					return srv.(HostAgentServer).Session(&ctrlSessionStream{ServerStream: stream})
				},
			},
		},
		Metadata: "api",
	}, srv)
}

// eventStreamServer adapts grpc.ServerStream to EventStreamServer.
type eventStreamServer struct {
	grpc.ServerStream
}

func (s *eventStreamServer) Send(m *Event) error { return s.ServerStream.SendMsg(m) }

// ctrlSessionStream adapts grpc.ServerStream to CtrlSessionStream.
type ctrlSessionStream struct {
	grpc.ServerStream
}

func (s *ctrlSessionStream) Send(m *CtrlMsg) error { return s.ServerStream.SendMsg(m) }
func (s *ctrlSessionStream) Recv() (*HostMsg, error) {
	var m HostMsg
	if err := s.ServerStream.RecvMsg(&m); err != nil {
		return nil, err
	}
	return &m, nil
}
