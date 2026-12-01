package bash

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// sessionEntry is Runtime Server-local state. runtimed owns the operation
// queue, so this entry only records the fenced workspace lifecycle.
type sessionEntry struct {
	mu             sync.RWMutex
	identity       *pb.SessionIdentity
	workDir        string
	sessionEnv     map[string]string
	state          pb.SessionState
	activity       time.Time
	leaseHeartbeat time.Time
}

// Session operation output is persisted in the resumable operation journal.
// Keep individual events below its 8 KiB encoded-record limit.
const sessionOperationOutputChunkBytes = 4 << 10

func (s *Server) RegisterSession(_ context.Context, registration *pb.RegisterSessionRequest) (*pb.SessionStatus, error) {
	identity, workingDir, err := s.validateSessionRegistration(registration)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	s.operationMu.Lock()
	defer s.operationMu.Unlock()

	if existing := s.session(identity.RunUid); existing != nil {
		if !existing.matches(identity) {
			return nil, status.Error(codes.FailedPrecondition, "session assignment is stale")
		}
		return existing.status(), nil
	}

	entry := &sessionEntry{
		identity:       cloneSessionIdentity(identity),
		workDir:        workingDir,
		sessionEnv:     maps.Clone(registration.Env),
		state:          pb.SessionState_SESSION_STATE_READY,
		activity:       time.Now(),
		leaseHeartbeat: time.Now(),
	}
	s.mu.Lock()
	s.sessions[identity.RunUid] = entry
	s.mu.Unlock()
	return entry.status(), nil
}

func (s *Server) GetSessionStatus(_ context.Context, req *pb.GetSessionStatusRequest) (*pb.SessionStatus, error) {
	entry, err := s.matchSession(req.GetIdentity())
	if err != nil {
		return nil, err
	}
	return entry.status(), nil
}

// applySessionOperation executes a non-streaming workspace mutation. runtimed
// owns admission and the Run extension API exposes these mutations only through
// the persistent Session WebSocket.
func (s *Server) applySessionOperation(ctx context.Context, req *pb.SessionOperationRequest) (*pb.SessionOperationResult, error) {
	entry, err := s.matchSession(req.GetIdentity())
	if err != nil {
		return nil, err
	}
	switch {
	case req.GetCommand() != nil:
		result, err := s.executeSessionCommand(ctx, entry, req.GetCommand())
		if err != nil {
			return nil, err
		}
		return &pb.SessionOperationResult{Command: result}, nil
	case req.GetWriteFile() != nil:
		if err := s.writeSessionFile(entry, req.GetWriteFile()); err != nil {
			return nil, err
		}
	case req.GetCreateDirectory() != nil:
		if err := s.createSessionDirectory(entry, req.GetCreateDirectory()); err != nil {
			return nil, err
		}
	case req.GetDeleteFile() != nil:
		if err := s.deleteSessionFile(entry, req.GetDeleteFile()); err != nil {
			return nil, err
		}
	case req.GetRenameFile() != nil:
		if err := s.renameSessionFile(entry, req.GetRenameFile()); err != nil {
			return nil, err
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "exactly one session operation is required")
	}
	return &pb.SessionOperationResult{}, nil
}

// sessionStream is one duplex operation channel for one Session assignment.
// runtimed serializes operations across streams; this type only enforces the
// per-stream lifecycle and forwards ordered events.
type sessionStream struct {
	server *Server
	entry  *sessionEntry
	stream pb.SessionRuntime_StreamSessionOperationServer
	cancel context.CancelFunc
	closed chan struct{}
	once   sync.Once

	sendMu sync.Mutex
	mu     sync.Mutex
	active *sessionStreamOperation
}

type sessionStreamOperation struct {
	id     string
	cancel context.CancelFunc
}

// StreamSessionOperation serves a persistent duplex channel for one Session.
// The first input frame opens the stream; later frames submit operations,
// cancel the active operation, or renew the lease.
func (s *Server) StreamSessionOperation(stream pb.SessionRuntime_StreamSessionOperationServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	open := first.GetOpen()
	if open == nil || open.GetIdentity() == nil {
		return status.Error(codes.InvalidArgument, "session operation stream must start with open")
	}
	entry, err := s.matchSession(open.GetIdentity())
	if err != nil {
		return err
	}
	entry.touchLease()
	ctx, cancel := context.WithCancel(stream.Context())
	value := &sessionStream{
		server: s,
		entry:  entry,
		stream: stream,
		cancel: cancel,
		closed: make(chan struct{}),
	}
	s.registerSessionStream(open.GetIdentity().GetRunUid(), value)
	defer func() {
		s.unregisterSessionStream(open.GetIdentity().GetRunUid(), value)
		value.close()
	}()

	if err := value.send(&pb.SessionOperationEvent{
		Event: &pb.SessionOperationEvent_Opened{Opened: &pb.SessionOperationOpened{
			LastLeaseHeartbeatUnixNano: entry.status().GetLastLeaseHeartbeatUnixNano(),
		}},
	}); err != nil {
		return err
	}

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
			case <-value.closed:
				return
			}
		}
	}()

	for {
		select {
		case <-value.closed:
			return nil
		case input := <-inputs:
			switch {
			case input.GetOpen() != nil:
				return status.Error(codes.InvalidArgument, "session operation stream is already open")
			case input.GetSubmit() != nil:
				if err := value.submit(ctx, input.GetSubmit()); err != nil {
					return err
				}
			case input.GetCancel() != nil:
				value.cancelOperation(input.GetCancel().GetOperationId())
			case input.GetHeartbeat() != nil:
				entry.touchLease()
			default:
				return status.Error(codes.InvalidArgument, "session operation input is required")
			}
		case err := <-recvErr:
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

func (ss *sessionStream) submit(ctx context.Context, request *pb.SessionOperationRequest) error {
	operationID := request.GetIdempotencyKey()
	if operationID == "" {
		return status.Error(codes.InvalidArgument, "session operation idempotency key is required")
	}
	if request.GetOperation() == nil {
		return status.Error(codes.InvalidArgument, "session operation payload is required")
	}
	ss.mu.Lock()
	if ss.active != nil {
		ss.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "session operation is already active")
	}
	operationCtx, cancel := context.WithCancel(ctx)
	operation := &sessionStreamOperation{id: operationID, cancel: cancel}
	ss.active = operation
	ss.mu.Unlock()
	go func() {
		defer func() {
			ss.mu.Lock()
			if ss.active == operation {
				ss.active = nil
			}
			ss.mu.Unlock()
			cancel()
		}()
		ss.execute(operationCtx, request, operationID)
	}()
	return nil
}

func (ss *sessionStream) execute(ctx context.Context, request *pb.SessionOperationRequest, operationID string) {
	emit := func(stream pb.SessionOperationOutputStream, data []byte) error {
		return ss.send(&pb.SessionOperationEvent{
			OperationId: operationID,
			Event:       &pb.SessionOperationEvent_Output{Output: &pb.SessionOperationOutput{Stream: stream, Data: data}},
		})
	}
	if command := request.GetCommand(); command != nil {
		result, err := ss.server.executeSessionCommandStreaming(ctx, ss.entry, command, emit)
		if err != nil {
			ss.finish(operationID)
			_ = ss.send(sessionOperationFailureEvent(operationID, err))
			return
		}
		terminal := proto.Clone(result).(*pb.SessionCommandResult)
		terminal.Stdout = nil
		terminal.Stderr = nil
		ss.finish(operationID)
		_ = ss.send(&pb.SessionOperationEvent{
			OperationId: operationID,
			Event:       &pb.SessionOperationEvent_Completed{Completed: &pb.SessionOperationResult{Command: terminal}},
		})
		return
	}
	response, err := ss.server.applySessionOperation(ctx, request)
	if err != nil {
		ss.finish(operationID)
		_ = ss.send(sessionOperationFailureEvent(operationID, err))
		return
	}
	ss.finish(operationID)
	_ = ss.send(&pb.SessionOperationEvent{
		OperationId: operationID,
		Event:       &pb.SessionOperationEvent_Completed{Completed: response},
	})
}

// finish clears the active operation before the terminal event is sent so a
// following submit cannot race the executor's deferred cleanup.
func (ss *sessionStream) finish(operationID string) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.active != nil && ss.active.id == operationID {
		ss.active = nil
	}
}

func (ss *sessionStream) send(event *pb.SessionOperationEvent) error {
	ss.sendMu.Lock()
	defer ss.sendMu.Unlock()
	return ss.stream.Send(event)
}

func (ss *sessionStream) cancelOperation(operationID string) {
	ss.mu.Lock()
	operation := ss.active
	ss.mu.Unlock()
	if operation == nil {
		return
	}
	if operationID == "" || operation.id == operationID {
		operation.cancel()
	}
}

func (ss *sessionStream) close() {
	ss.once.Do(func() {
		close(ss.closed)
		if ss.cancel != nil {
			ss.cancel()
		}
		ss.mu.Lock()
		if ss.active != nil {
			ss.active.cancel()
		}
		ss.mu.Unlock()
	})
}

func (s *Server) registerSessionStream(runUID string, stream *sessionStream) {
	s.sessionStreamsMu.Lock()
	defer s.sessionStreamsMu.Unlock()
	if s.sessionStreams[runUID] == nil {
		s.sessionStreams[runUID] = make(map[*sessionStream]struct{})
	}
	s.sessionStreams[runUID][stream] = struct{}{}
}

func (s *Server) unregisterSessionStream(runUID string, stream *sessionStream) {
	s.sessionStreamsMu.Lock()
	defer s.sessionStreamsMu.Unlock()
	streams := s.sessionStreams[runUID]
	if streams == nil {
		return
	}
	delete(streams, stream)
	if len(streams) == 0 {
		delete(s.sessionStreams, runUID)
	}
}

func (s *Server) closeSessionStreams(runUID string) {
	s.sessionStreamsMu.Lock()
	streams := make([]*sessionStream, 0, len(s.sessionStreams[runUID]))
	for stream := range s.sessionStreams[runUID] {
		streams = append(streams, stream)
	}
	s.sessionStreamsMu.Unlock()
	for _, stream := range streams {
		stream.close()
	}
}

func sessionOperationFailureEvent(operationID string, err error) *pb.SessionOperationEvent {
	code := status.Code(err)
	return &pb.SessionOperationEvent{
		OperationId: operationID,
		Event: &pb.SessionOperationEvent_Failed{Failed: &pb.SessionOperationFailure{
			Code:    int32(code),
			Message: status.Convert(err).Message(),
		}},
	}
}

func (s *Server) executeSessionCommand(ctx context.Context, entry *sessionEntry, commandRequest *pb.SessionCommand) (*pb.SessionCommandResult, error) {
	if (len(commandRequest.Argv) == 0) == (commandRequest.Shell == "") {
		return nil, status.Error(codes.InvalidArgument, "exactly one of argv or shell is required")
	}
	workingDir, err := sessionPath(entry, commandRequest.WorkingDirectory, true)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	commandCtx, cancel := sessionCommandContext(ctx, commandRequest.TimeoutMillis)
	defer cancel()
	command := sessionCommand(commandCtx, commandRequest)
	command.Dir = workingDir
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Stdin = bytes.NewReader(commandRequest.Stdin)
	stdout := newBoundedBuffer(s.outputLimit)
	stderr := newBoundedBuffer(s.outputLimit)
	stdoutPipe, err := command.StdoutPipe()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create stdout pipe: %v", err)
	}
	stderrPipe, err := command.StderrPipe()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create stderr pipe: %v", err)
	}
	command.Env = sessionCommandEnv(entry.sessionEnv, commandRequest.Env)

	waitCh, err := startManagedCommand(command)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "start session command: %v", err)
	}
	outputDone := make(chan struct{})
	go func() {
		var readers sync.WaitGroup
		readers.Add(2)
		go func() { defer readers.Done(); _, _ = io.Copy(&stdout, stdoutPipe) }()
		go func() { defer readers.Done(); _, _ = io.Copy(&stderr, stderrPipe) }()
		readers.Wait()
		close(outputDone)
	}()
	defer entry.touch()

	select {
	case result := <-waitCh:
		<-outputDone
		return &pb.SessionCommandResult{
			ExitCode: sessionCommandExitCode(result),
			Stdout:   []byte(stdout.String()),
			Stderr:   []byte(stderr.String()),
		}, nil
	case <-commandCtx.Done():
		_ = terminateProcessGroupAndWait(command.Process.Pid, waitCh, s.sessionTerminationGrace)
		<-outputDone
		if errors.Is(commandCtx.Err(), context.DeadlineExceeded) {
			return &pb.SessionCommandResult{
				ExitCode: -1,
				Stdout:   []byte(stdout.String()),
				Stderr:   []byte(stderr.String()),
				TimedOut: true,
			}, nil
		}
		return nil, status.FromContextError(commandCtx.Err()).Err()
	}
}

func (s *Server) executeSessionCommandStreaming(
	ctx context.Context,
	entry *sessionEntry,
	commandRequest *pb.SessionCommand,
	emit func(pb.SessionOperationOutputStream, []byte) error,
) (*pb.SessionCommandResult, error) {
	if (len(commandRequest.Argv) == 0) == (commandRequest.Shell == "") {
		return nil, status.Error(codes.InvalidArgument, "exactly one of argv or shell is required")
	}
	workingDir, err := sessionPath(entry, commandRequest.WorkingDirectory, true)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	commandCtx, cancel := sessionCommandContext(ctx, commandRequest.TimeoutMillis)
	defer cancel()
	command := sessionCommand(commandCtx, commandRequest)
	command.Dir = workingDir
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Stdin = bytes.NewReader(commandRequest.Stdin)
	stdout := newBoundedBuffer(s.outputLimit)
	stderr := newBoundedBuffer(s.outputLimit)
	stdoutPipe, err := command.StdoutPipe()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create stdout pipe: %v", err)
	}
	stderrPipe, err := command.StderrPipe()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create stderr pipe: %v", err)
	}
	command.Env = sessionCommandEnv(entry.sessionEnv, commandRequest.Env)

	waitCh, err := startManagedCommand(command)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "start session command: %v", err)
	}
	var emitMu sync.Mutex
	outputErrors := make(chan error, 2)
	outputDone := make(chan struct{})
	go func() {
		var readers sync.WaitGroup
		readers.Add(2)
		go func() {
			defer readers.Done()
			if err := copySessionOutput(&stdout, stdoutPipe, pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDOUT, emit, &emitMu); err != nil {
				outputErrors <- err
			}
		}()
		go func() {
			defer readers.Done()
			if err := copySessionOutput(&stderr, stderrPipe, pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDERR, emit, &emitMu); err != nil {
				outputErrors <- err
			}
		}()
		readers.Wait()
		close(outputDone)
	}()
	defer entry.touch()

	select {
	case result := <-waitCh:
		<-outputDone
		select {
		case outputErr := <-outputErrors:
			return nil, outputErr
		default:
		}
		return &pb.SessionCommandResult{
			ExitCode: sessionCommandExitCode(result),
			Stdout:   []byte(stdout.String()),
			Stderr:   []byte(stderr.String()),
		}, nil
	case outputErr := <-outputErrors:
		_ = terminateProcessGroupAndWait(command.Process.Pid, waitCh, s.sessionTerminationGrace)
		<-outputDone
		return nil, outputErr
	case <-commandCtx.Done():
		_ = terminateProcessGroupAndWait(command.Process.Pid, waitCh, s.sessionTerminationGrace)
		<-outputDone
		if errors.Is(commandCtx.Err(), context.DeadlineExceeded) {
			return &pb.SessionCommandResult{
				ExitCode: -1,
				Stdout:   []byte(stdout.String()),
				Stderr:   []byte(stderr.String()),
				TimedOut: true,
			}, nil
		}
		return nil, status.FromContextError(commandCtx.Err()).Err()
	}
}

func copySessionOutput(
	buffer *boundedBuffer,
	reader io.Reader,
	stream pb.SessionOperationOutputStream,
	emit func(pb.SessionOperationOutputStream, []byte) error,
	emitMu *sync.Mutex,
) error {
	chunk := make([]byte, sessionOperationOutputChunkBytes)
	for {
		count, readErr := reader.Read(chunk)
		if count > 0 {
			wasTruncated := buffer.truncated
			before := buffer.buffer.Len()
			_, _ = buffer.Write(chunk[:count])
			after := buffer.buffer.Len()
			if after > before {
				if err := emitSessionOutput(emit, emitMu, stream, chunk[:after-before]); err != nil {
					return err
				}
			}
			if !wasTruncated && buffer.truncated {
				if err := emitSessionOutput(emit, emitMu, stream, []byte(outputTruncatedMarker)); err != nil {
					return err
				}
			}
		}
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

func emitSessionOutput(emit func(pb.SessionOperationOutputStream, []byte) error, emitMu *sync.Mutex, stream pb.SessionOperationOutputStream, data []byte) error {
	if len(data) == 0 || emit == nil {
		return nil
	}
	copy := append([]byte(nil), data...)
	emitMu.Lock()
	defer emitMu.Unlock()
	return emit(stream, copy)
}

func (s *Server) ReadSessionFile(_ context.Context, req *pb.ReadSessionFileRequest) (*pb.ReadSessionFileResponse, error) {
	entry, err := s.matchSession(req.GetIdentity())
	if err != nil {
		return nil, err
	}
	path, err := sessionPath(entry, req.Path, false)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	maxBytes := req.MaxBytes
	if maxBytes <= 0 {
		return nil, status.Error(codes.InvalidArgument, "max bytes must be positive")
	}
	maxBytes = min(maxBytes, int64(s.outputLimit))
	file, err := os.Open(path)
	if err != nil {
		return nil, sessionFileError("open", err)
	}
	defer file.Close()
	contents, err := ioReadAllLimit(file, maxBytes)
	if err != nil {
		return nil, sessionFileError("read", err)
	}
	return &pb.ReadSessionFileResponse{Contents: contents[:min(int64(len(contents)), maxBytes)], Truncated: int64(len(contents)) > maxBytes}, nil
}

func (s *Server) ListSessionFiles(_ context.Context, req *pb.ListSessionFilesRequest) (*pb.ListSessionFilesResponse, error) {
	entry, err := s.matchSession(req.GetIdentity())
	if err != nil {
		return nil, err
	}
	page, err := sessionFilePageRequest(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	directory, err := sessionPath(entry, req.Path, true)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	entries, hasMore, err := readSessionFilePage(directory, page.after, page.limit)
	if err != nil {
		return nil, sessionFileError("list", err)
	}
	response := &pb.ListSessionFilesResponse{Entries: make([]*pb.SessionFileInfo, 0, len(entries))}
	for _, item := range entries {
		info, err := item.Info()
		if err != nil {
			return nil, sessionFileError("stat", err)
		}
		response.Entries = append(response.Entries, &pb.SessionFileInfo{Path: item.Name(), Directory: item.IsDir(), SizeBytes: info.Size()})
	}
	if hasMore {
		response.NextPageToken, err = page.nextToken(entries[len(entries)-1].Name())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "encode next page token: %v", err)
		}
	}
	return response, nil
}

func (s *Server) writeSessionFile(entry *sessionEntry, req *pb.SessionFileWrite) error {
	if len(req.Contents) > s.outputLimit {
		return status.Error(codes.ResourceExhausted, "file contents exceed the Runtime Server transfer limit")
	}
	path, err := sessionPath(entry, req.Path, false)
	if err != nil && req.CreateParents {
		path, err = sessionPathWithMissingParent(entry, req.Path, false)
		if err == nil {
			err = createSessionParents(entry, path)
		}
		if err == nil {
			path, err = sessionPath(entry, req.Path, false)
		}
	}
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if err := os.WriteFile(path, req.Contents, 0o644); err != nil {
		return sessionFileError("write", err)
	}
	entry.touch()
	return nil
}

func (s *Server) createSessionDirectory(entry *sessionEntry, req *pb.SessionDirectoryCreate) error {
	path, err := sessionPath(entry, req.Path, false)
	if err != nil {
		path, err = sessionPathWithMissingParent(entry, req.Path, false)
		if err == nil {
			err = createSessionParents(entry, path)
		}
		if err == nil {
			path, err = sessionPath(entry, req.Path, false)
		}
	}
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if err := os.MkdirAll(path, 0o755); err != nil {
		return sessionFileError("create directory", err)
	}
	entry.touch()
	return nil
}

func (s *Server) deleteSessionFile(entry *sessionEntry, req *pb.SessionFileDelete) error {
	path, err := sessionPath(entry, req.Path, false)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	info, err := os.Lstat(path)
	if err != nil {
		return sessionFileError("stat", err)
	}
	if info.IsDir() && !req.Recursive {
		return status.Error(codes.FailedPrecondition, "recursive must be true to delete a directory")
	}
	if req.Recursive {
		err = os.RemoveAll(path)
	} else {
		err = os.Remove(path)
	}
	if err != nil {
		return sessionFileError("delete", err)
	}
	entry.touch()
	return nil
}

func (s *Server) renameSessionFile(entry *sessionEntry, req *pb.SessionFileRename) error {
	source, err := sessionPath(entry, req.SourcePath, false)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	destination, err := sessionPath(entry, req.DestinationPath, false)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if _, err := os.Lstat(destination); err == nil {
		if !req.Overwrite {
			return status.Error(codes.AlreadyExists, "destination already exists")
		}
		if err := os.RemoveAll(destination); err != nil {
			return sessionFileError("replace destination", err)
		}
	} else if !os.IsNotExist(err) {
		return sessionFileError("stat destination", err)
	}
	if err := os.Rename(source, destination); err != nil {
		return sessionFileError("rename", err)
	}
	entry.touch()
	return nil
}

func (s *Server) CloseSession(_ context.Context, req *pb.CloseSessionRequest) (*pb.CloseSessionResponse, error) {
	identity := req.GetIdentity()
	if err := validateSessionIdentity(identity); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	s.operationMu.Lock()
	defer s.operationMu.Unlock()
	entry := s.session(identity.RunUid)
	if entry == nil {
		s.closeSessionStreams(identity.RunUid)
		return &pb.CloseSessionResponse{Identity: cloneSessionIdentity(identity)}, nil
	}
	if !entry.matches(identity) {
		return nil, status.Error(codes.FailedPrecondition, "session assignment is stale")
	}
	s.closeSessionStreams(identity.RunUid)
	entry.close()
	s.mu.Lock()
	if s.sessions[identity.RunUid] == entry {
		delete(s.sessions, identity.RunUid)
	}
	s.mu.Unlock()
	return &pb.CloseSessionResponse{Identity: cloneSessionIdentity(identity)}, nil
}

func (s *Server) validateSessionRegistration(req *pb.RegisterSessionRequest) (*pb.SessionIdentity, string, error) {
	if req == nil {
		return nil, "", fmt.Errorf("session registration is required")
	}
	if err := validateSessionIdentity(req.GetIdentity()); err != nil {
		return nil, "", err
	}
	workingDir, err := s.runtimeWorkingDir(req.WorkingDir)
	if err != nil {
		return nil, "", err
	}
	return cloneSessionIdentity(req.Identity), workingDir, nil
}

func validateSessionIdentity(identity *pb.SessionIdentity) error {
	if identity == nil || identity.RunUid == "" || identity.AssignedPodUid == "" {
		return fmt.Errorf("session run uid and assigned pod uid are required")
	}
	return nil
}

func (s *Server) session(runUID string) *sessionEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sessions[runUID]
}

func (s *Server) matchSession(identity *pb.SessionIdentity) (*sessionEntry, error) {
	if err := validateSessionIdentity(identity); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	entry := s.session(identity.RunUid)
	if entry == nil {
		return nil, status.Error(codes.NotFound, "session not found")
	}
	if !entry.matches(identity) {
		return nil, status.Error(codes.FailedPrecondition, "session assignment is stale")
	}
	return entry, nil
}

func (e *sessionEntry) matches(identity *pb.SessionIdentity) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.identity.RunUid == identity.RunUid && e.identity.AssignedPodUid == identity.AssignedPodUid
}

func (e *sessionEntry) status() *pb.SessionStatus {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return &pb.SessionStatus{
		Identity:                   cloneSessionIdentity(e.identity),
		State:                      e.state,
		LastActivityUnixNano:       e.activity.UnixNano(),
		LastLeaseHeartbeatUnixNano: e.leaseHeartbeat.UnixNano(),
	}
}

func (e *sessionEntry) close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.state = pb.SessionState_SESSION_STATE_CLOSED
	e.activity = time.Now()
}

func (e *sessionEntry) touch() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.activity = time.Now()
}

func (e *sessionEntry) touchLease() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.leaseHeartbeat = time.Now()
}

func sessionCommand(ctx context.Context, req *pb.SessionCommand) *exec.Cmd {
	if req.Shell != "" {
		return exec.CommandContext(ctx, "bash", "-c", req.Shell)
	}
	return exec.CommandContext(ctx, req.Argv[0], req.Argv[1:]...)
}

func sessionCommandContext(ctx context.Context, timeoutMillis int64) (context.Context, context.CancelFunc) {
	if timeoutMillis <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, time.Duration(timeoutMillis)*time.Millisecond)
}

func sessionCommandEnv(sessionEnv, commandEnv map[string]string) []string {
	env := make(map[string]string)
	for _, item := range os.Environ() {
		name, value, ok := strings.Cut(item, "=")
		if ok {
			env[name] = value
		}
	}
	for name, value := range sessionEnv {
		env[name] = value
	}
	for name, value := range commandEnv {
		env[name] = value
	}
	names := slices.Sorted(maps.Keys(env))
	values := make([]string, 0, len(names))
	for _, name := range names {
		values = append(values, name+"="+env[name])
	}
	return values
}

func sessionCommandExitCode(result commandWaitResult) int32 {
	if result.err == nil && result.status.Exited() && result.status.ExitStatus() == 0 {
		return 0
	}
	if result.err == nil && result.status.Exited() {
		return int32(result.status.ExitStatus())
	}
	return -1
}

func sessionPath(entry *sessionEntry, requested string, allowRoot bool) (string, error) {
	candidate, root, err := sessionPathWithRoot(entry, requested, allowRoot)
	if err != nil {
		return "", err
	}
	if candidate == root {
		return root, nil
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(candidate))
	if err != nil {
		return "", fmt.Errorf("resolve file parent: %w", err)
	}
	if err := ensureWithinSessionWorkspace(root, parent); err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(candidate); err == nil {
		if err := ensureWithinSessionWorkspace(root, resolved); err != nil {
			return "", err
		}
	}
	return candidate, nil
}

func sessionPathWithMissingParent(entry *sessionEntry, requested string, allowRoot bool) (string, error) {
	candidate, root, err := sessionPathWithRoot(entry, requested, allowRoot)
	if err != nil {
		return "", err
	}
	ancestor := filepath.Dir(candidate)
	for {
		if _, err := os.Lstat(ancestor); err == nil {
			break
		} else if !os.IsNotExist(err) {
			return "", fmt.Errorf("inspect file parent: %w", err)
		}
		next := filepath.Dir(ancestor)
		if next == ancestor {
			return "", fmt.Errorf("file path must not escape the session workspace")
		}
		ancestor = next
	}
	resolvedAncestor, err := filepath.EvalSymlinks(ancestor)
	if err != nil {
		return "", fmt.Errorf("resolve file parent: %w", err)
	}
	if err := ensureWithinSessionWorkspace(root, resolvedAncestor); err != nil {
		return "", err
	}
	return candidate, nil
}

func sessionPathWithRoot(entry *sessionEntry, requested string, allowRoot bool) (string, string, error) {
	entry.mu.RLock()
	root := entry.workDir
	entry.mu.RUnlock()
	if requested == "" {
		if allowRoot {
			return root, root, nil
		}
		return "", "", fmt.Errorf("file path is required")
	}
	if filepath.IsAbs(requested) {
		return "", "", fmt.Errorf("file path must be workspace-relative")
	}
	cleaned := filepath.Clean(requested)
	if cleaned == "." {
		if allowRoot {
			return root, root, nil
		}
		return "", "", fmt.Errorf("file path must not be the workspace root")
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", "", fmt.Errorf("file path must not escape the workspace")
	}
	return filepath.Join(root, cleaned), root, nil
}

func createSessionParents(entry *sessionEntry, path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create parent directory: %w", err)
	}
	return nil
}

func ensureWithinSessionWorkspace(root, path string) error {
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return fmt.Errorf("resolve session workspace: %w", err)
	}
	relative, err := filepath.Rel(resolvedRoot, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return fmt.Errorf("file path must not escape the session workspace")
	}
	return nil
}

func ioReadAllLimit(file *os.File, limit int64) ([]byte, error) {
	return io.ReadAll(io.LimitReader(file, limit+1))
}

func sessionFileError(operation string, err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return status.Errorf(codes.NotFound, "%s session file: %v", operation, err)
	}
	return status.Errorf(codes.Internal, "%s session file: %v", operation, err)
}

func cloneSessionIdentity(identity *pb.SessionIdentity) *pb.SessionIdentity {
	if identity == nil {
		return nil
	}
	return &pb.SessionIdentity{RunUid: identity.RunUid, AssignedPodUid: identity.AssignedPodUid}
}
