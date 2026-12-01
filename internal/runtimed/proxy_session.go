package runtimed

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
	"github.com/kruntimes/kruntimes/internal/runtimed/session"
)

const (
	sessionForwardedMetadataKey   = "kruntimes-session-forwarded"
	runtimeRunIndexField          = "spec.runtime"
	maxSessionOperationEventBytes = 64 << 10
)

// sessionRuntimeProxy serves Console-originated SessionRuntime requests on a
// runtimed Pod. The owner Pod proxies accepted calls to its local Runtime
// Server; another Pod forwards the request once to that owner.
type sessionRuntimeProxy struct {
	pb.UnimplementedSessionRuntimeServer

	reader      client.Reader
	podReader   client.Reader
	local       pb.SessionRuntimeClient
	namespace   string
	runtimeName string
	podName     string
	statusPort  string
	// operationQueue must be the same instance as Controller.SessionOperationQueue.
	operationQueue *session.OperationQueue
	operationStore *session.OperationStore
	runtimeStreams *session.StreamManager
	dialPeer       func(context.Context, string) (pb.SessionRuntimeClient, io.Closer, error)
	logWriter      io.Writer
	logMu          sync.Mutex
}

type sessionRoute struct {
	run    *v1alpha1.Run
	ctx    context.Context
	client pb.SessionRuntimeClient
	closer io.Closer
	owner  bool
}

func newSessionRuntimeProxy(
	reader client.Reader,
	podReader client.Reader,
	local pb.SessionRuntimeClient,
	namespace, runtimeName, podName, statusPort string,
	// operationQueue must be the same instance as Controller.SessionOperationQueue.
	operationQueue *session.OperationQueue,
) *sessionRuntimeProxy {
	return &sessionRuntimeProxy{
		reader:         reader,
		podReader:      podReader,
		local:          local,
		namespace:      namespace,
		runtimeName:    runtimeName,
		podName:        podName,
		statusPort:     statusPort,
		operationQueue: operationQueue,
		operationStore: session.NewOperationStore(session.NewMemoryJournalBackend(), session.JournalRetention{}),
		runtimeStreams: session.NewStreamManager(local),
		dialPeer:       dialSessionRuntimePeer,
		logWriter:      os.Stdout,
	}
}

func (s *sessionRuntimeProxy) GetSessionStatus(ctx context.Context, req *pb.GetSessionStatusRequest) (*pb.SessionStatus, error) {
	route, err := s.route(ctx, req.GetIdentity())
	if err != nil {
		return nil, err
	}
	defer route.closer.Close()
	return route.client.GetSessionStatus(route.ctx, req)
}

// StreamSessionOperation serves one duplex Session operation channel. The first
// input frame opens the stream; subsequent frames submit operations, cancel the
// active operation, or renew the lease. Queue ownership remains with the owner
// runtimed even when the stream first reaches a different Runtime Pod.
func (s *sessionRuntimeProxy) StreamSessionOperation(stream pb.SessionRuntime_StreamSessionOperationServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	open := first.GetOpen()
	if open == nil || open.GetIdentity() == nil {
		return status.Error(codes.InvalidArgument, "session operation stream must start with open")
	}
	route, err := s.route(stream.Context(), open.GetIdentity())
	if err != nil {
		return err
	}
	defer func() { _ = route.closer.Close() }()
	if !route.owner {
		return s.forwardSessionOperationStream(stream, first, route)
	}
	return s.serveOwnerSessionOperationStream(stream, route)
}

func (s *sessionRuntimeProxy) forwardSessionOperationStream(
	stream pb.SessionRuntime_StreamSessionOperationServer,
	first *pb.SessionOperationInput,
	route sessionRoute,
) error {
	peer, err := route.client.StreamSessionOperation(route.ctx)
	if err != nil {
		return err
	}
	if err := peer.Send(first); err != nil {
		return err
	}
	errCh := make(chan error, 2)
	done := make(chan struct{})
	var finishOnce sync.Once
	finish := func(err error) {
		finishOnce.Do(func() {
			if err != nil {
				errCh <- err
				return
			}
			close(done)
		})
	}
	go func() {
		for {
			input, err := stream.Recv()
			if err != nil {
				if err == io.EOF {
					_ = peer.CloseSend()
					finish(nil)
					return
				}
				finish(err)
				return
			}
			if err := peer.Send(input); err != nil {
				finish(err)
				return
			}
		}
	}()
	go func() {
		for {
			event, err := peer.Recv()
			if err != nil {
				if err == io.EOF {
					finish(nil)
					return
				}
				finish(err)
				return
			}
			if err := stream.Send(event); err != nil {
				finish(err)
				return
			}
		}
	}()
	select {
	case err := <-errCh:
		return err
	case <-done:
		return nil
	case <-route.ctx.Done():
		return status.FromContextError(route.ctx.Err()).Err()
	}
}

func (s *sessionRuntimeProxy) serveOwnerSessionOperationStream(
	stream pb.SessionRuntime_StreamSessionOperationServer,
	route sessionRoute,
) error {
	if s.runtimeStreams == nil {
		return status.Error(codes.FailedPrecondition, "Session Runtime stream manager is not configured")
	}
	// Opening the Runtime Server stream records the server-observed lease
	// timestamp for this connection and replaces the previous unary touch. A
	// reused stream still needs an explicit heartbeat so a new external
	// connection refreshes the Runtime Server recovery timestamp.
	runtimeStream, err := s.runtimeStreams.Ensure(route.run)
	if err != nil {
		return err
	}
	if err := runtimeStream.Heartbeat(); err != nil {
		return err
	}
	lease := time.Now()
	s.operationQueue.RenewLease(string(route.run.UID), lease)
	if err := stream.Send(&pb.SessionOperationEvent{
		Event: &pb.SessionOperationEvent_Opened{Opened: &pb.SessionOperationOpened{
			LastLeaseHeartbeatUnixNano: lease.UnixNano(),
		}},
	}); err != nil {
		return err
	}

	ctx := stream.Context()
	done := make(chan struct{})
	defer close(done)
	events := make(chan *pb.SessionOperationEvent, 16)
	senderErr := make(chan error, 1)
	go func() {
		for {
			select {
			case event := <-events:
				if err := stream.Send(event); err != nil {
					senderErr <- err
					return
				}
			case <-done:
				return
			}
		}
	}()
	inputs := make(chan *pb.SessionOperationInput)
	recvErr := make(chan error, 1)
	go func() {
		for {
			input, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			select {
			case inputs <- input:
			case <-done:
				return
			}
		}
	}()

	sendEvent := func(event *pb.SessionOperationEvent) error {
		select {
		case events <- event:
			return nil
		case <-done:
			return status.Error(codes.Canceled, "session operation stream closed")
		}
	}

	var activeMu sync.Mutex
	var active *sessionOperationState
	var streamErr error
	streamClosed := false
	for streamErr == nil && !streamClosed {
		select {
		case input := <-inputs:
			switch {
			case input.GetOpen() != nil:
				streamErr = status.Error(codes.InvalidArgument, "session operation stream is already open")
			case input.GetSubmit() != nil:
				streamErr = s.startSessionOperation(ctx, route, input.GetSubmit(), &activeMu, &active, sendEvent)
			case input.GetCancel() != nil:
				streamErr = cancelActiveSessionOperation(input.GetCancel().GetOperationId(), &activeMu, &active)
			case input.GetHeartbeat() != nil:
				streamErr = s.renewSessionOperationLease(ctx, route)
			default:
				streamErr = status.Error(codes.InvalidArgument, "session operation input is required")
			}
		case err := <-senderErr:
			streamErr = err
		case err := <-recvErr:
			if err == io.EOF {
				streamClosed = true
			} else {
				streamErr = err
			}
		}
	}
	activeMu.Lock()
	if active != nil {
		active.cancel()
	}
	activeMu.Unlock()
	return streamErr
}

type sessionOperationState struct {
	id     string
	cancel context.CancelFunc
}

func (s *sessionRuntimeProxy) startSessionOperation(
	streamCtx context.Context,
	route sessionRoute,
	request *pb.SessionOperationRequest,
	activeMu *sync.Mutex,
	active **sessionOperationState,
	send func(*pb.SessionOperationEvent) error,
) error {
	operationID := request.GetIdempotencyKey()
	if operationID == "" {
		return status.Error(codes.InvalidArgument, "session operation idempotency key is required")
	}
	if request.GetOperation() == nil && request.GetAfterSequence() < 0 {
		return status.Error(codes.InvalidArgument, "session operation cursor cannot be negative")
	}
	activeMu.Lock()
	if *active != nil {
		activeMu.Unlock()
		return status.Error(codes.FailedPrecondition, "session operation is already active")
	}
	operationCtx, cancel := context.WithCancel(streamCtx)
	*active = &sessionOperationState{id: operationID, cancel: cancel}
	activeMu.Unlock()
	finish := func() {
		activeMu.Lock()
		if *active != nil && (*active).id == operationID {
			*active = nil
		}
		activeMu.Unlock()
	}
	go func() {
		defer func() {
			finish()
			cancel()
		}()
		s.runSessionOperation(operationCtx, route, request, send, finish)
	}()
	return nil
}

func cancelActiveSessionOperation(
	operationID string,
	activeMu *sync.Mutex,
	active **sessionOperationState,
) error {
	activeMu.Lock()
	defer activeMu.Unlock()
	if *active == nil || operationID == "" {
		// A cancel racing with a terminal event is stale; the operation is
		// already finished, so keep the stream usable.
		return nil
	}
	if (*active).id != operationID {
		return nil
	}
	(*active).cancel()
	return nil
}

func (s *sessionRuntimeProxy) renewSessionOperationLease(ctx context.Context, route sessionRoute) error {
	identity, err := session.IdentityForRun(route.run)
	if err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	// Revalidate the assignment on every heartbeat.
	if _, err := s.sessionRun(ctx, identity); err != nil {
		return err
	}
	s.operationQueue.RenewLease(string(route.run.UID), time.Now())
	stream, err := s.runtimeStreams.Ensure(route.run)
	if err != nil {
		return err
	}
	return stream.Heartbeat()
}

// runSessionOperation executes one submitted operation and emits its ordered
// events. The caller has already admitted it to the per-connection state.
func (s *sessionRuntimeProxy) runSessionOperation(
	ctx context.Context,
	route sessionRoute,
	request *pb.SessionOperationRequest,
	send func(*pb.SessionOperationEvent) error,
	finish func(),
) {
	operationID := request.GetIdempotencyKey()
	sendAndFinish := func(event *pb.SessionOperationEvent) error {
		if event.GetOperationId() == "" {
			event.OperationId = operationID
		}
		if err := send(event); err != nil {
			return err
		}
		if event.GetCompleted() != nil || event.GetFailed() != nil {
			finish()
		}
		return nil
	}
	if request.GetOperation() == nil {
		// An attach request carries only the idempotency key and cursor. It
		// never reaches the Runtime Server and never re-executes the operation.
		if err := s.attachSessionOperation(ctx, route.run, operationID, request.GetAfterSequence(), sendAndFinish); err != nil {
			_ = sendAndFinish(sessionOperationFailure(request.GetAfterSequence()+1, err))
		}
		return
	}
	digest, err := sessionOperationRequestDigest(request)
	if err != nil {
		_ = sendAndFinish(sessionOperationFailure(1, status.Error(codes.InvalidArgument, err.Error())))
		return
	}
	persistenceCtx, cancelPersistence := sessionOperationPersistenceContext()
	_, created, err := s.operationStore.Begin(persistenceCtx, route.run, operationID, digest)
	cancelPersistence()
	if err != nil {
		_ = sendAndFinish(sessionOperationFailure(1, err))
		return
	}
	if !created {
		if err := s.attachSessionOperation(ctx, route.run, operationID, request.GetAfterSequence(), sendAndFinish); err != nil {
			_ = sendAndFinish(sessionOperationFailure(request.GetAfterSequence()+1, err))
		}
		return
	}

	sequence := int64(0)
	accepted := false
	started := time.Now()
	var streamedStdout, streamedStderr []byte
	var completed *pb.SessionOperationResult
	var failure *pb.SessionOperationFailure
	persistAndSend := func(event *pb.SessionOperationEvent) error {
		event.OperationId = operationID
		persistenceCtx, cancelPersistence := sessionOperationPersistenceContext()
		err := s.operationStore.Append(persistenceCtx, route.run, operationID, event)
		cancelPersistence()
		if err != nil {
			return err
		}
		return sendAndFinish(event)
	}
	_, operationErr := s.operationQueue.ExecuteWithAdmission(ctx, route.run, func() error {
		sequence++
		if err := persistAndSend(sessionOperationAccepted(sequence, operationID)); err != nil {
			return err
		}
		accepted = true
		return nil
	}, func(operationCtx context.Context) (*pb.SessionOperationResult, error) {
		stream, err := s.runtimeStreams.Ensure(route.run)
		if err != nil {
			return nil, err
		}
		result, streamFailure, err := stream.Submit(operationCtx, request, func(event *pb.SessionOperationEvent) error {
			if err := validateRuntimeSessionOperationEvent(event); err != nil {
				return err
			}
			sequence++
			event.Sequence = sequence
			event.OperationId = operationID
			switch {
			case event.GetCompleted() != nil:
				// Keep a private log projection with streamed output attached;
				// the persisted terminal event stays small.
				completed = proto.Clone(event.GetCompleted()).(*pb.SessionOperationResult)
				if command := completed.GetCommand(); command != nil {
					if len(streamedStdout) > 0 {
						command.Stdout = streamedStdout
					}
					if len(streamedStderr) > 0 {
						command.Stderr = streamedStderr
					}
				}
			case event.GetFailed() != nil:
				failure = event.GetFailed()
			case event.GetOutput() != nil:
				switch event.GetOutput().GetStream() {
				case pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDOUT:
					streamedStdout = append(streamedStdout, event.GetOutput().GetData()...)
				case pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDERR:
					streamedStderr = append(streamedStderr, event.GetOutput().GetData()...)
				}
			}
			return persistAndSend(event)
		})
		if err != nil {
			return nil, err
		}
		if streamFailure != nil {
			return nil, status.Error(codes.Code(streamFailure.GetCode()), streamFailure.GetMessage())
		}
		return result, nil
	})

	logErr := operationErr
	if failure != nil {
		logErr = status.Error(codes.Code(failure.GetCode()), failure.GetMessage())
	}
	s.emitSessionOperationLog(route.run, request, completed, logErr, time.Since(started))
	if operationErr == nil || completed != nil || failure != nil {
		return
	}
	if !accepted {
		_ = persistAndSend(sessionOperationFailure(1, operationErr))
		return
	}
	sequence++
	_ = persistAndSend(sessionOperationFailure(sequence, operationErr))
}

// attachSessionOperation attaches to an existing operation's event journal,
// replays retained events after the cursor, and then follows live events. It
// never submits to the Runtime Server and never re-executes the operation.
func (s *sessionRuntimeProxy) attachSessionOperation(
	ctx context.Context,
	run *v1alpha1.Run,
	operationID string,
	afterSequence int64,
	send func(*pb.SessionOperationEvent) error,
) error {
	if afterSequence < 0 {
		return status.Error(codes.InvalidArgument, "session operation cursor cannot be negative")
	}
	if !s.operationStore.Active(run, operationID) {
		persistenceCtx, cancelPersistence := sessionOperationPersistenceContext()
		record, err := s.operationStore.Record(persistenceCtx, run, operationID)
		cancelPersistence()
		if err != nil {
			return err
		}
		if !record.Terminal {
			failed := sessionOperationFailure(int64(len(record.Events)+1), status.Error(codes.Unavailable, "session operation interrupted by runtimed restart"))
			persistenceCtx, cancelPersistence := sessionOperationPersistenceContext()
			err := s.operationStore.Append(persistenceCtx, run, operationID, failed)
			cancelPersistence()
			if err != nil {
				return err
			}
		}
	}
	events, updates, cancel, err := s.operationStore.Subscribe(ctx, run, operationID, afterSequence)
	if err != nil {
		return err
	}
	defer cancel()
	for _, event := range events {
		event.OperationId = operationID
		if err := send(event); err != nil {
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case event, ok := <-updates:
			if !ok {
				return nil
			}
			event.OperationId = operationID
			if err := send(event); err != nil {
				return err
			}
		}
	}
}

func sessionOperationRequestDigest(request *pb.SessionOperationRequest) (string, error) {
	if request == nil || request.GetOperation() == nil {
		return "", errors.New("session operation payload is required")
	}
	clone := proto.Clone(request).(*pb.SessionOperationRequest)
	clone.Identity = nil
	clone.IdempotencyKey = ""
	clone.AfterSequence = 0
	encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(clone)
	if err != nil {
		return "", fmt.Errorf("marshal session operation for idempotency: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func sessionOperationPersistenceContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}

func validateRuntimeSessionOperationEvent(event *pb.SessionOperationEvent) error {
	if proto.Size(event) > maxSessionOperationEventBytes {
		return status.Error(codes.ResourceExhausted, "Runtime Server Session event exceeds the size limit")
	}
	if event.GetOpened() != nil || event.GetAccepted() != nil {
		return status.Error(codes.InvalidArgument, "Runtime Server emitted an owner-only Session event")
	}
	if event.GetOutput() != nil {
		stream := event.GetOutput().GetStream()
		if stream != pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDOUT && stream != pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDERR {
			return status.Error(codes.InvalidArgument, "Runtime Server Session output stream is invalid")
		}
	}
	if event.GetProgress() != nil && event.GetProgress().GetKind() == pb.SessionOperationProgressKind_SESSION_OPERATION_PROGRESS_KIND_UNSPECIFIED {
		return status.Error(codes.InvalidArgument, "Runtime Server Session progress kind is required")
	}
	return nil
}

func sessionOperationAccepted(sequence int64, operationID string) *pb.SessionOperationEvent {
	return &pb.SessionOperationEvent{
		Sequence:    sequence,
		OperationId: operationID,
		Event:       &pb.SessionOperationEvent_Accepted{Accepted: &pb.SessionOperationAccepted{OperationId: operationID}},
	}
}

func sessionOperationFailure(sequence int64, operationErr error) *pb.SessionOperationEvent {
	code := status.Code(operationErr)
	return &pb.SessionOperationEvent{
		Sequence: sequence,
		Event: &pb.SessionOperationEvent_Failed{Failed: &pb.SessionOperationFailure{
			Code:    int32(code),
			Message: status.Convert(operationErr).Message(),
		}},
	}
}

func (s *sessionRuntimeProxy) emitSessionOperationLog(
	run *v1alpha1.Run,
	request *pb.SessionOperationRequest,
	response *pb.SessionOperationResult,
	operationErr error,
	duration time.Duration,
) {
	if run == nil || s.logWriter == nil {
		return
	}
	operation := sessionOperationName(request)
	outcome, statusCode := sessionOperationOutcome(response, operationErr)
	var exitCode *int32
	timedOut := false
	if command := response.GetCommand(); command != nil {
		exitCode = &command.ExitCode
		timedOut = command.TimedOut
	}

	s.logMu.Lock()
	defer s.logMu.Unlock()
	if command := response.GetCommand(); command != nil {
		s.emitSessionStream(run, "stdout", string(command.Stdout), operation, outcome, statusCode, exitCode, timedOut, duration)
		s.emitSessionStream(run, "stderr", string(command.Stderr), operation, outcome, statusCode, exitCode, timedOut, duration)
	}
	audit := executionLogLineFor(run, s.podName, "audit", "session operation completed")
	audit.Operation = operation
	audit.Outcome = outcome
	audit.StatusCode = statusCode
	audit.ExitCode = exitCode
	audit.TimedOut = timedOut
	audit.DurationMilliseconds = duration.Milliseconds()
	writeExecutionLogLine(s.logWriter, audit)
}

func (s *sessionRuntimeProxy) emitSessionStream(
	run *v1alpha1.Run,
	stream, content, operation, outcome, statusCode string,
	exitCode *int32,
	timedOut bool,
	duration time.Duration,
) {
	for _, message := range strings.Split(strings.TrimSuffix(content, "\n"), "\n") {
		if message == "" {
			continue
		}
		line := executionLogLineFor(run, s.podName, stream, strings.TrimSuffix(message, "\r"))
		line.Operation = operation
		line.Outcome = outcome
		line.StatusCode = statusCode
		line.ExitCode = exitCode
		line.TimedOut = timedOut
		line.DurationMilliseconds = duration.Milliseconds()
		writeExecutionLogLine(s.logWriter, line)
	}
}

func sessionOperationName(request *pb.SessionOperationRequest) string {
	switch {
	case request.GetCommand() != nil:
		return "command"
	case request.GetWriteFile() != nil:
		return "write_file"
	case request.GetCreateDirectory() != nil:
		return "create_directory"
	case request.GetDeleteFile() != nil:
		return "delete_file"
	case request.GetRenameFile() != nil:
		return "rename_file"
	default:
		return "unknown"
	}
}

func sessionOperationOutcome(response *pb.SessionOperationResult, operationErr error) (string, string) {
	if operationErr != nil {
		code := status.Code(operationErr)
		switch code {
		case codes.Canceled:
			return "cancelled", code.String()
		case codes.DeadlineExceeded:
			return "timed_out", code.String()
		default:
			return "failed", code.String()
		}
	}
	if command := response.GetCommand(); command != nil {
		switch {
		case command.TimedOut:
			return "timed_out", ""
		case command.ExitCode != 0:
			return "failed", ""
		}
	}
	return "succeeded", ""
}

func (s *sessionRuntimeProxy) ReadSessionFile(ctx context.Context, req *pb.ReadSessionFileRequest) (*pb.ReadSessionFileResponse, error) {
	route, err := s.route(ctx, req.GetIdentity())
	if err != nil {
		return nil, err
	}
	defer route.closer.Close()
	return route.client.ReadSessionFile(route.ctx, req)
}

func (s *sessionRuntimeProxy) ListSessionFiles(ctx context.Context, req *pb.ListSessionFilesRequest) (*pb.ListSessionFilesResponse, error) {
	route, err := s.route(ctx, req.GetIdentity())
	if err != nil {
		return nil, err
	}
	defer route.closer.Close()
	return route.client.ListSessionFiles(route.ctx, req)
}

func (s *sessionRuntimeProxy) route(ctx context.Context, identity *pb.SessionIdentity) (sessionRoute, error) {
	run, err := s.sessionRun(ctx, identity)
	if err != nil {
		return sessionRoute{}, err
	}
	if run.Status.AssignedPod == s.podName {
		return sessionRoute{run: run, ctx: ctx, client: s.local, closer: nopCloser{}, owner: true}, nil
	}
	if forwarded(ctx) {
		return sessionRoute{}, status.Error(codes.FailedPrecondition, "forwarded session request did not reach its assigned Runtime Pod")
	}

	owner := &corev1.Pod{}
	ownerKey := client.ObjectKey{Namespace: run.Namespace, Name: run.Status.AssignedPod}
	if err := s.podReader.Get(ctx, ownerKey, owner); err != nil {
		if apierrors.IsNotFound(err) {
			return sessionRoute{}, status.Error(codes.Unavailable, "assigned Runtime Pod is not available")
		}
		return sessionRoute{}, status.Errorf(codes.Internal, "get assigned Runtime Pod: %v", err)
	}
	if string(owner.UID) != identity.GetAssignedPodUid() ||
		owner.Labels["runtime"] != s.runtimeName ||
		owner.Status.PodIP == "" {
		return sessionRoute{}, status.Error(codes.Unavailable, "assigned Runtime Pod is not available")
	}

	forwardedCtx := withForwardedMarker(ctx)
	peer, closer, err := s.dialPeer(forwardedCtx, net.JoinHostPort(owner.Status.PodIP, s.statusPort))
	if err != nil {
		return sessionRoute{}, status.Errorf(codes.Unavailable, "dial assigned Runtime Pod: %v", err)
	}
	return sessionRoute{run: run, ctx: forwardedCtx, client: peer, closer: closer}, nil
}

func (s *sessionRuntimeProxy) sessionRun(ctx context.Context, identity *pb.SessionIdentity) (*v1alpha1.Run, error) {
	if identity == nil || identity.GetRunUid() == "" || identity.GetAssignedPodUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "session run uid and assigned pod uid are required")
	}
	if s.reader == nil || s.podReader == nil || s.local == nil || s.namespace == "" || s.runtimeName == "" || s.podName == "" {
		return nil, status.Error(codes.FailedPrecondition, "SessionRuntime proxy is not configured")
	}

	var runs v1alpha1.RunList
	if err := s.reader.List(ctx, &runs,
		client.InNamespace(s.namespace),
		client.MatchingFields{runtimeRunIndexField: s.runtimeName},
	); err != nil {
		return nil, status.Errorf(codes.Internal, "list Session Runs: %v", err)
	}
	for i := range runs.Items {
		run := &runs.Items[i]
		if string(run.UID) != identity.GetRunUid() {
			continue
		}
		if run.Spec.Runtime != s.runtimeName || run.Spec.Mode.Session == nil {
			return nil, status.Error(codes.NotFound, "session Run is not served by this Runtime")
		}
		if run.Status.AssignedPodUID != identity.GetAssignedPodUid() || run.Status.AssignedPod == "" {
			return nil, status.Error(codes.FailedPrecondition, "session assignment is stale")
		}
		if run.Status.Phase != v1alpha1.RunReady {
			return nil, status.Errorf(codes.FailedPrecondition, "session Run is %s, not Ready", run.Status.Phase)
		}
		return run, nil
	}
	return nil, status.Error(codes.NotFound, "session Run not found")
}

func forwarded(ctx context.Context) bool {
	values := metadata.ValueFromIncomingContext(ctx, sessionForwardedMetadataKey)
	return len(values) > 0
}

func withForwardedMarker(ctx context.Context) context.Context {
	values, _ := metadata.FromIncomingContext(ctx)
	forwardedValues := values.Copy()
	forwardedValues.Append(sessionForwardedMetadataKey, "true")
	return metadata.NewOutgoingContext(ctx, forwardedValues)
}

func runtimePeerTarget(address string) string {
	// grpc.NewClient resolves bare targets with DNS. Owner routing uses a Pod IP,
	// so force the passthrough resolver instead of attempting a DNS lookup for
	// that literal IP.
	return "passthrough:///" + address
}

func dialSessionRuntimePeer(_ context.Context, address string) (pb.SessionRuntimeClient, io.Closer, error) {
	connection, err := grpc.NewClient(runtimePeerTarget(address), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, fmt.Errorf("create SessionRuntime client: %w", err)
	}
	return pb.NewSessionRuntimeClient(connection), connection, nil
}

type nopCloser struct{}

func (nopCloser) Close() error { return nil }
