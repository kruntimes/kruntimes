package session

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

const (
	streamHandshakeTimeout = 10 * time.Second
	streamCancelDrain      = 10 * time.Second
	streamEventBuffer      = 64
)

// StreamManager owns at most one duplex operation stream per
// Session between the owner runtimed and its local Runtime Server. The stream
// survives individual Console connections so operations, cancellation, and
// lease heartbeats share one ordered channel.
type StreamManager struct {
	mu      sync.Mutex
	client  pb.SessionRuntimeClient
	streams map[string]*runtimeStream
}

func NewStreamManager(client pb.SessionRuntimeClient) *StreamManager {
	return &StreamManager{
		client:  client,
		streams: make(map[string]*runtimeStream),
	}
}

// Ensure returns the Session's healthy Runtime Server stream, opening it when
// no stream exists or the previous stream failed.
func (m *StreamManager) Ensure(run *v1alpha1.Run) (*runtimeStream, error) {
	if m == nil || m.client == nil {
		return nil, status.Error(codes.FailedPrecondition, "Session Runtime stream manager is not configured")
	}
	identity, err := IdentityForRun(run)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	key := string(run.UID)

	m.mu.Lock()
	defer m.mu.Unlock()
	if stream := m.streams[key]; stream != nil && !stream.closed() {
		return stream, nil
	}
	stream, err := m.open(key, identity)
	if err != nil {
		return nil, err
	}
	m.streams[key] = stream
	return stream, nil
}

func (m *StreamManager) open(runUID string, identity *pb.SessionIdentity) (*runtimeStream, error) {
	ctx, cancel := context.WithCancel(context.Background())
	timer := time.AfterFunc(streamHandshakeTimeout, cancel)
	defer timer.Stop()

	stream, err := m.client.StreamSessionOperation(ctx)
	if err != nil {
		cancel()
		return nil, status.Errorf(codes.Unavailable, "open Runtime Server Session stream: %v", err)
	}
	if err := stream.Send(&pb.SessionOperationInput{Input: &pb.SessionOperationInput_Open{
		Open: &pb.SessionOperationOpen{Identity: identity},
	}}); err != nil {
		cancel()
		return nil, status.Errorf(codes.Unavailable, "send Runtime Server Session open: %v", err)
	}
	opened, err := stream.Recv()
	if err != nil {
		cancel()
		return nil, status.Errorf(codes.Unavailable, "open Runtime Server Session stream: %v", err)
	}
	if opened.GetOpened() == nil {
		cancel()
		return nil, status.Error(codes.Internal, "Runtime Server Session stream did not confirm open")
	}
	timer.Stop()

	value := &runtimeStream{
		manager: m,
		runUID:  runUID,
		stream:  stream,
		cancel:  cancel,
		done:    make(chan struct{}),
	}
	go value.readLoop()
	return value, nil
}

func (m *StreamManager) remove(runUID string, stream *runtimeStream) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.streams[runUID] == stream {
		delete(m.streams, runUID)
	}
}

type runtimeStream struct {
	manager *StreamManager
	runUID  string

	stream pb.SessionRuntime_StreamSessionOperationClient
	cancel context.CancelFunc

	sendMu sync.Mutex

	mu         sync.Mutex
	current    *runtimeOperation
	err        error
	closedFlag bool
	done       chan struct{}
}

type runtimeOperation struct {
	id     string
	events chan *pb.SessionOperationEvent
	done   chan struct{}
}

func (s *runtimeStream) readLoop() {
	for {
		event, err := s.stream.Recv()
		if err != nil {
			s.fail(err)
			return
		}
		if event.GetOpened() != nil {
			continue
		}
		s.mu.Lock()
		operation := s.current
		s.mu.Unlock()
		if operation == nil {
			continue
		}
		if event.GetOperationId() != "" && event.GetOperationId() != operation.id {
			continue
		}
		select {
		case operation.events <- event:
		case <-operation.done:
		case <-s.done:
			return
		}
	}
}

// Submit sends one operation on the Session stream and forwards every Runtime
// Server event to emit. It returns after the terminal event or a transport
// error. Operations are serialized by the owner's FIFO queue, so only one
// submission is active at a time.
func (s *runtimeStream) Submit(
	ctx context.Context,
	request *pb.SessionOperationRequest,
	emit func(*pb.SessionOperationEvent) error,
) (*pb.SessionOperationResult, *pb.SessionOperationFailure, error) {
	operationID := request.GetIdempotencyKey()
	if operationID == "" {
		return nil, nil, status.Error(codes.InvalidArgument, "session operation idempotency key is required")
	}
	operation := &runtimeOperation{
		id:     operationID,
		events: make(chan *pb.SessionOperationEvent, streamEventBuffer),
		done:   make(chan struct{}),
	}
	s.mu.Lock()
	if s.closedFlag {
		err := s.streamErrorLocked()
		s.mu.Unlock()
		return nil, nil, err
	}
	if s.current != nil {
		s.mu.Unlock()
		return nil, nil, status.Error(codes.FailedPrecondition, "session operation is already active")
	}
	s.current = operation
	s.mu.Unlock()
	defer s.clear(operation)

	if err := s.send(&pb.SessionOperationInput{Input: &pb.SessionOperationInput_Submit{Submit: request}}); err != nil {
		return nil, nil, err
	}
	for {
		select {
		case <-ctx.Done():
			// The operation deadline or caller cancellation must stop the
			// Runtime Server process even though the shared stream stays open.
			_ = s.send(&pb.SessionOperationInput{Input: &pb.SessionOperationInput_Cancel{
				Cancel: &pb.SessionOperationCancel{OperationId: operationID},
			}})
			// Drain the Runtime Server terminal event before admitting the next
			// operation. Otherwise the next submit can race the executor's
			// still-active operation and be rejected.
			s.drainCancelled(operation)
			return nil, nil, status.FromContextError(ctx.Err()).Err()
		case <-s.done:
			s.mu.Lock()
			err := s.streamErrorLocked()
			s.mu.Unlock()
			return nil, nil, err
		case event, ok := <-operation.events:
			if !ok {
				return nil, nil, status.Error(codes.Unavailable, "Runtime Server Session stream closed")
			}
			if err := emit(event); err != nil {
				_ = s.send(&pb.SessionOperationInput{Input: &pb.SessionOperationInput_Cancel{
					Cancel: &pb.SessionOperationCancel{OperationId: operationID},
				}})
				return nil, nil, err
			}
			switch {
			case event.GetCompleted() != nil:
				return event.GetCompleted(), nil, nil
			case event.GetFailed() != nil:
				return nil, event.GetFailed(), nil
			}
		}
	}
}

// drainCancelled waits briefly for the Runtime Server to acknowledge a cancel
// and clear its active operation. A broken or unresponsive stream is bounded by
// the drain timeout.
func (s *runtimeStream) drainCancelled(operation *runtimeOperation) {
	timer := time.NewTimer(streamCancelDrain)
	defer timer.Stop()
	for {
		select {
		case event, ok := <-operation.events:
			if !ok {
				return
			}
			if event.GetCompleted() != nil || event.GetFailed() != nil {
				return
			}
		case <-operation.done:
			return
		case <-s.done:
			return
		case <-timer.C:
			return
		}
	}
}

// Heartbeat forwards one server-observed lease renewal to the Runtime Server.
func (s *runtimeStream) Heartbeat() error {
	return s.send(&pb.SessionOperationInput{Input: &pb.SessionOperationInput_Heartbeat{
		Heartbeat: &pb.SessionOperationHeartbeat{},
	}})
}

func (s *runtimeStream) send(input *pb.SessionOperationInput) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if err := s.stream.Send(input); err != nil {
		s.fail(err)
		return status.Errorf(codes.Unavailable, "send Runtime Server Session input: %v", err)
	}
	return nil
}

func (s *runtimeStream) clear(operation *runtimeOperation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current != operation {
		return
	}
	s.current = nil
	close(operation.done)
}

func (s *runtimeStream) fail(err error) {
	s.mu.Lock()
	if s.closedFlag {
		s.mu.Unlock()
		return
	}
	s.closedFlag = true
	s.err = normalizeSessionStreamError(err)
	close(s.done)
	s.mu.Unlock()
	s.cancel()
	s.manager.remove(s.runUID, s)
}

func (s *runtimeStream) closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closedFlag
}

func (s *runtimeStream) streamErrorLocked() error {
	if s.err != nil {
		return s.err
	}
	return status.Error(codes.Unavailable, "Runtime Server Session stream closed")
}

func normalizeSessionStreamError(err error) error {
	if err == nil {
		return nil
	}
	converted := status.Convert(err)
	if converted.Code() == codes.Canceled {
		return status.Error(codes.Unavailable, "Runtime Server Session stream closed")
	}
	return converted.Err()
}
