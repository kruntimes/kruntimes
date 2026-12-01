package bash

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kruntimes/kruntimes/internal/execpath"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
)

const (
	defaultOutputLimitBytes = 1024 * 1024
	processTerminationGrace = 2 * time.Second
	outputTruncatedMarker   = "\n[output truncated]\n"
)

type boundedBuffer struct {
	buffer    bytes.Buffer
	limit     int
	truncated bool
}

func newBoundedBuffer(limit int) boundedBuffer {
	return boundedBuffer{limit: limit}
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if b.limit <= 0 {
		b.truncated = b.truncated || len(p) > 0
		return len(p), nil
	}
	remaining := b.limit - b.buffer.Len()
	if remaining > 0 {
		writeBytes := min(remaining, len(p))
		_, _ = b.buffer.Write(p[:writeBytes])
	}
	if len(p) > remaining {
		b.truncated = true
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string {
	output := b.buffer.String()
	if b.truncated {
		output += outputTruncatedMarker
	}
	return output
}

type executionEntry struct {
	mu       sync.RWMutex
	state    pb.ExecutionState
	exitCode int32
	errMsg   string
	stdout   boundedBuffer
	stderr   boundedBuffer
	cancel   context.CancelFunc
	done     chan struct{}
}

type executionOutput struct {
	entry  *executionEntry
	stderr bool
}

func (w executionOutput) Write(p []byte) (int, error) {
	w.entry.mu.Lock()
	defer w.entry.mu.Unlock()
	if w.stderr {
		return w.entry.stderr.Write(p)
	}
	return w.entry.stdout.Write(p)
}

func newExecutionEntry(cancel context.CancelFunc, outputLimit int) *executionEntry {
	return &executionEntry{
		state:  pb.ExecutionState_EXECUTION_STATE_RUNNING,
		stdout: newBoundedBuffer(outputLimit),
		stderr: newBoundedBuffer(outputLimit),
		cancel: cancel,
		done:   make(chan struct{}),
	}
}

func (e *executionEntry) complete(state pb.ExecutionState, exitCode int32, errMsg string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.state = state
	e.exitCode = exitCode
	e.errMsg = errMsg
}

func (e *executionEntry) snapshot(id string) *pb.StatusResponse {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return &pb.StatusResponse{
		Id:           id,
		State:        e.state,
		ExitCode:     e.exitCode,
		Stdout:       e.stdout.String(),
		Stderr:       e.stderr.String(),
		ErrorMessage: e.errMsg,
	}
}

// Server implements the Runtime gRPC service by executing bash commands.
type Server struct {
	pb.UnimplementedRuntimeServer
	pb.UnimplementedFunctionRuntimeServer
	pb.UnimplementedSessionRuntimeServer

	operationMu sync.RWMutex
	mu          sync.RWMutex
	executions  map[string]*executionEntry
	functions   map[string]*functionEntry
	sessions    map[string]*sessionEntry
	workDir     string
	outputLimit int

	// sessionStreams tracks open duplex operation streams so CloseSession can
	// terminate them before local state is removed.
	sessionStreamsMu sync.Mutex
	sessionStreams   map[string]map[*sessionStream]struct{}

	// sessionTerminationGrace bounds the graceful SIGTERM period for Session
	// commands before their process group is force-killed.
	sessionTerminationGrace time.Duration
}

func NewServer(workDir string) *Server {
	return newServer(workDir, defaultOutputLimitBytes, processTerminationGrace)
}

func NewServerWithOutputLimit(workDir string, outputLimit int) *Server {
	return newServer(workDir, outputLimit, processTerminationGrace)
}

// NewServerWithSessionTerminationGrace configures only Session command
// termination. Task and Function execution retain their existing behavior.
func NewServerWithSessionTerminationGrace(workDir string, grace time.Duration) *Server {
	return newServer(workDir, defaultOutputLimitBytes, grace)
}

func newServer(workDir string, outputLimit int, sessionTerminationGrace time.Duration) *Server {
	enableChildSubreaper()

	if workDir == "" {
		workDir = "/workspace"
	}
	if sessionTerminationGrace <= 0 {
		sessionTerminationGrace = processTerminationGrace
	}
	return &Server{
		executions:              make(map[string]*executionEntry),
		functions:               make(map[string]*functionEntry),
		sessions:                make(map[string]*sessionEntry),
		sessionStreams:          make(map[string]map[*sessionStream]struct{}),
		workDir:                 workDir,
		outputLimit:             outputLimit,
		sessionTerminationGrace: sessionTerminationGrace,
	}
}

func (s *Server) Execute(ctx context.Context, req *pb.ExecuteRequest) (*pb.ExecuteResponse, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "request id is required")
	}

	// Serialize replacement and cancellation without blocking Status or List.
	s.operationMu.Lock()
	defer s.operationMu.Unlock()

	if existing := s.execution(req.Id); existing != nil {
		existing.cancel()
		if err := waitForExecution(ctx, existing.done); err != nil {
			return nil, err
		}
	}

	executionCtx, cancel := executionContext(req.TimeoutSeconds)
	entry := newExecutionEntry(cancel, s.outputLimit)
	s.mu.Lock()
	s.executions[req.Id] = entry
	s.mu.Unlock()

	go s.execute(executionCtx, req, entry)
	return &pb.ExecuteResponse{Id: req.Id}, nil
}

func (s *Server) Status(_ context.Context, req *pb.StatusRequest) (*pb.StatusResponse, error) {
	entry := s.execution(req.Id)
	if entry == nil {
		return nil, status.Errorf(codes.NotFound, "request %s not found", req.Id)
	}
	return entry.snapshot(req.Id), nil
}

func (s *Server) List(context.Context, *pb.ListRequest) (*pb.ListResponse, error) {
	s.mu.RLock()
	entries := make(map[string]*executionEntry, len(s.executions))
	for id, entry := range s.executions {
		entries[id] = entry
	}
	s.mu.RUnlock()

	resp := &pb.ListResponse{Entries: make([]*pb.StatusResponse, 0, len(entries))}
	for id, entry := range entries {
		resp.Entries = append(resp.Entries, entry.snapshot(id))
	}
	return resp, nil
}

func (s *Server) Cancel(ctx context.Context, req *pb.CancelRequest) (*pb.CancelResponse, error) {
	s.operationMu.Lock()
	defer s.operationMu.Unlock()

	entry := s.execution(req.Id)
	if entry == nil {
		return nil, status.Errorf(codes.NotFound, "request %s not found", req.Id)
	}
	entry.cancel()
	if err := waitForExecution(ctx, entry.done); err != nil {
		return nil, err
	}

	s.mu.Lock()
	if s.executions[req.Id] == entry {
		delete(s.executions, req.Id)
	}
	s.mu.Unlock()
	return &pb.CancelResponse{}, nil
}

func (s *Server) Forget(_ context.Context, req *pb.ForgetRequest) (*pb.ForgetResponse, error) {
	s.operationMu.Lock()
	defer s.operationMu.Unlock()

	entry := s.execution(req.Id)
	if entry == nil {
		return nil, status.Errorf(codes.NotFound, "request %s not found", req.Id)
	}
	select {
	case <-entry.done:
	default:
		return nil, status.Errorf(codes.FailedPrecondition, "request %s is still running", req.Id)
	}

	s.mu.Lock()
	if s.executions[req.Id] == entry {
		delete(s.executions, req.Id)
	}
	s.mu.Unlock()
	return &pb.ForgetResponse{}, nil
}

func (s *Server) Health(context.Context, *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Healthy: true}, nil
}

func (s *Server) execution(id string) *executionEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.executions[id]
}

func (s *Server) execute(ctx context.Context, req *pb.ExecuteRequest, entry *executionEntry) {
	defer close(entry.done)
	defer entry.cancel()

	workDir := req.WorkingDir
	if workDir == "" {
		workDir = filepath.Join(s.workDir, req.Id)
	}
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		entry.complete(pb.ExecutionState_EXECUTION_STATE_FAILED, 0, fmt.Sprintf("mkdir: %v", err))
		return
	}

	cmd, err := buildCommand(req, workDir)
	if err != nil {
		entry.complete(pb.ExecutionState_EXECUTION_STATE_FAILED, 0, err.Error())
		return
	}
	cmd.Dir = workDir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Env = append(cmd.Env, os.Environ()...)
	for k, v := range req.Env {
		cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", k, v))
	}

	if err := ctx.Err(); err != nil {
		entry.complete(cancelledResult(err))
		return
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		entry.complete(pb.ExecutionState_EXECUTION_STATE_FAILED, 0, fmt.Sprintf("create stdout pipe: %v", err))
		return
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		entry.complete(pb.ExecutionState_EXECUTION_STATE_FAILED, 0, fmt.Sprintf("create stderr pipe: %v", err))
		return
	}
	waitCh, err := startManagedCommand(cmd)
	if err != nil {
		entry.complete(pb.ExecutionState_EXECUTION_STATE_FAILED, 0, err.Error())
		return
	}
	outputDone := make(chan struct{})
	go func() {
		var readers sync.WaitGroup
		readers.Add(2)
		go func() {
			defer readers.Done()
			_, _ = io.Copy(executionOutput{entry: entry}, stdoutPipe)
		}()
		go func() {
			defer readers.Done()
			_, _ = io.Copy(executionOutput{entry: entry, stderr: true}, stderrPipe)
		}()
		readers.Wait()
		close(outputDone)
	}()

	var runResult commandWaitResult
	select {
	case runResult = <-waitCh:
		<-outputDone
		entry.complete(commandResult(runResult))
	case <-ctx.Done():
		runResult = terminateProcessGroupAndWait(cmd.Process.Pid, waitCh, processTerminationGrace)
		<-outputDone
		entry.complete(cancelledResult(ctx.Err()))
	}

	result := entry.snapshot(req.Id)
	klog.V(3).Infof("Run %s finished: state=%v exit=%d", req.Id, result.State, result.ExitCode)
}

func buildCommand(req *pb.ExecuteRequest, workDir string) (*exec.Cmd, error) {
	entrypoint, err := execpath.ResolveEntrypoint(req.Entrypoint, "script")
	if err != nil {
		return nil, err
	}
	scriptPath := filepath.Join(workDir, entrypoint)
	if _, err := os.Stat(scriptPath); err == nil {
		return exec.Command("bash", append([]string{scriptPath}, req.Args...)...), nil
	}
	if isExplicitShellCommand(req.Args) {
		return exec.Command(req.Args[0], req.Args[1:]...), nil
	}
	switch len(req.Args) {
	case 0:
		return nil, errors.New("no args or script provided")
	case 1:
		return exec.Command("bash", "-c", req.Args[0]), nil
	default:
		return exec.Command("bash", "-c", strings.Join(req.Args, "\n")+"\n"), nil
	}
}

func isExplicitShellCommand(args []string) bool {
	return len(args) >= 3 && (args[0] == "sh" || args[0] == "bash") && args[1] == "-c"
}

func executionContext(timeoutSeconds int64) (context.Context, context.CancelFunc) {
	if timeoutSeconds <= 0 {
		return context.WithCancel(context.Background())
	}
	return context.WithTimeout(context.Background(), time.Duration(timeoutSeconds)*time.Second)
}

func waitForExecution(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func commandResult(result commandWaitResult) (pb.ExecutionState, int32, string) {
	if result.err == nil && result.status.Exited() && result.status.ExitStatus() == 0 {
		return pb.ExecutionState_EXECUTION_STATE_SUCCEEDED, 0, ""
	}
	if result.err != nil {
		return pb.ExecutionState_EXECUTION_STATE_FAILED, 0, result.err.Error()
	}
	return pb.ExecutionState_EXECUTION_STATE_FAILED, int32(result.status.ExitStatus()), fmt.Sprintf("exit status %d", result.status.ExitStatus())
}

func cancelledResult(err error) (pb.ExecutionState, int32, string) {
	if errors.Is(err, context.DeadlineExceeded) {
		return pb.ExecutionState_EXECUTION_STATE_FAILED, -1, "timeout"
	}
	return pb.ExecutionState_EXECUTION_STATE_FAILED, -1, "cancelled"
}

func terminateProcessGroup(pid int, signal syscall.Signal) {
	if pid <= 0 {
		return
	}
	if err := syscall.Kill(-pid, signal); err != nil && !errors.Is(err, syscall.ESRCH) {
		klog.V(2).Infof("Failed to signal process group %d: %v", pid, err)
	}
}

func terminateProcessGroupAndWait(pid int, waitCh <-chan commandWaitResult, grace time.Duration) commandWaitResult {
	terminateProcessGroup(pid, syscall.SIGTERM)

	timer := time.NewTimer(grace)
	defer timer.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	var (
		commandDone bool
		groupDone   bool
		waitResult  commandWaitResult
		graceC      = timer.C
	)
	for !commandDone || !groupDone {
		select {
		case waitResult = <-waitCh:
			commandDone = true
			waitCh = nil
			groupDone = !processGroupExists(pid)
		case <-ticker.C:
			groupDone = !processGroupExists(pid)
		case <-graceC:
			terminateProcessGroup(pid, syscall.SIGKILL)
			graceC = nil
		}
	}
	return waitResult
}

func processGroupExists(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(-pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
