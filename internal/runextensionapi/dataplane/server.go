// Package dataplane serves Run data-plane HTTP requests. It owns the Session
// operation protocol and history, the Session file
// adapters, and Function invocation. Callers must authenticate and authorize a
// request before invoking these handlers; this package makes no authorization
// decision.
package dataplane

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kruntimes/kruntimes/api/runextensionapi"
	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	runtimedv1 "github.com/kruntimes/kruntimes/api/runtimed/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

const (
	defaultRuntimeServicePort = 9093

	// DefaultMaxRequestBodyBytes is the maximum size of a data-plane JSON request.
	DefaultMaxRequestBodyBytes int64 = 1 << 20
	// DefaultMaxResponseBodyBytes is the maximum size of a data-plane JSON response.
	DefaultMaxResponseBodyBytes int64 = 1 << 20
)

var errRequestBodyTooLarge = errors.New("data-plane request body exceeds configured limit")

// SessionRuntimeDialer creates a SessionRuntime client for a Runtime Service.
type SessionRuntimeDialer interface {
	Dial(context.Context, string) (pb.SessionRuntimeClient, io.Closer, error)
}

// SessionHistoryDialer creates a client for the runtimed journal history service.
type SessionHistoryDialer interface {
	DialSessionHistory(context.Context, string) (runtimedv1.SessionHistoryClient, io.Closer, error)
}

// FunctionRuntimeDialer creates the runtimed FunctionRuntime proxy client.
type FunctionRuntimeDialer interface {
	DialFunction(context.Context, string) (pb.FunctionRuntimeClient, io.Closer, error)
}

// Server handles already-authorized Run data-plane requests.
type Server struct {
	Dialer               SessionRuntimeDialer
	FunctionDialer       FunctionRuntimeDialer
	SessionHistoryDialer SessionHistoryDialer
	RuntimePort          int
	// MaxRequestBodyBytes bounds data-plane JSON request bodies. Values less
	// than one use the default.
	MaxRequestBodyBytes int64
	// MaxResponseBodyBytes bounds data-plane generated JSON responses. Values
	// less than one use the default.
	MaxResponseBodyBytes int64
}

// StreamSession serves a Session Run after the caller has authenticated and
// authorized the request.
func (s *Server) StreamSession(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run) {
	if r.Method != http.MethodGet {
		s.methodNotAllowed(w)
		return
	}
	if run == nil || run.Spec.Mode.Session == nil {
		s.writeError(w, http.StatusNotFound, "Session Run not found")
		return
	}
	if run.Status.Phase != v1alpha1.RunReady || run.Status.AssignedPodUID == "" {
		s.writeError(w, http.StatusConflict, "Session Run is not Ready")
		return
	}
	if s.Dialer == nil {
		s.writeError(w, http.StatusServiceUnavailable, "Session Runtime dialer is not configured")
		return
	}
	if !websocket.IsWebSocketUpgrade(r) {
		s.writeError(w, http.StatusUpgradeRequired, "WebSocket upgrade is required")
		return
	}
	s.streamOperationWebSocket(w, r, run)
}

// GetSessionStatus returns readiness and bounded metadata for a Session Run.
func (s *Server) GetSessionStatus(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run) {
	if r.Method != http.MethodGet {
		s.methodNotAllowed(w)
		return
	}
	client, closer, err := s.runtimeClient(r.Context(), run)
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	defer closer.Close()
	response, err := client.GetSessionStatus(r.Context(), &pb.GetSessionStatusRequest{Identity: sessionIdentity(run)})
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, newSessionStatusResponse(response))
}

// ServeFunction invokes one Function Run after the caller has authenticated and
// authorized the request.
func (s *Server) ServeFunction(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run) {
	if r.Method != http.MethodPost {
		s.methodNotAllowed(w)
		return
	}
	if run == nil || run.Spec.Mode.Function == nil {
		s.writeError(w, http.StatusNotFound, "function Run not found")
		return
	}
	if run.Status.Phase != v1alpha1.RunReady || run.Status.AssignedPodUID == "" {
		s.writeError(w, http.StatusConflict, "function Run is not Ready")
		return
	}
	if s.FunctionDialer == nil {
		s.writeError(w, http.StatusServiceUnavailable, "Function Runtime dialer is not configured")
		return
	}
	input, err := s.functionInput(r)
	if err != nil {
		if errors.Is(err, errRequestBodyTooLarge) {
			s.writeError(w, http.StatusRequestEntityTooLarge, err.Error())
			return
		}
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	id := r.Header.Get("X-Kruntime-Invocation-ID")
	if len(id) > 128 {
		s.writeError(w, http.StatusBadRequest, "invocation ID exceeds 128 bytes")
		return
	}
	client, closer, err := s.functionClient(r.Context(), run)
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	defer closer.Close()
	response, err := client.InvokeFunction(r.Context(), &pb.InvokeFunctionRequest{Registration: &pb.FunctionRegistration{RunUid: string(run.UID)}, InvocationId: id, Input: input, ContentType: "application/json"})
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, runextensionapi.FunctionInvocationResult{InvocationID: response.GetInvocationId(), Output: response.GetOutput(), ContentType: response.GetContentType(), Outputs: response.GetOutputs()})
}

// ServeSessionFiles serves one bounded, paginated page of a Session Run's
// workspace.
func (s *Server) ServeSessionFiles(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run) {
	if r.Method != http.MethodGet {
		s.methodNotAllowed(w)
		return
	}
	s.listSessionFiles(w, r, run)
}

// ServeSessionFile serves one bounded workspace-relative file from a Session
// Run.
func (s *Server) ServeSessionFile(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run, path string) {
	if r.Method != http.MethodGet {
		s.methodNotAllowed(w)
		return
	}
	if path == "" {
		s.endpointNotFound(w)
		return
	}
	s.readSessionFile(w, r, run, path)
}

// streamOperationWebSocket upgrades one authorized request to a persistent
// Session connection. It opens one duplex Runtime stream per connection and
// forwards send, cancel, and heartbeat frames over it.
func (s *Server) streamOperationWebSocket(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run) {
	connection, err := sessionOperationWebSocketUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = connection.Close() }()
	connection.SetReadLimit(s.maxRequestBodyBytes())

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	client, closer, err := s.runtimeClient(ctx, run)
	if err != nil {
		s.writeWebSocketError(connection, err)
		return
	}
	// A gRPC ClientConn may wait for transport teardown in Close. Run it off the
	// WebSocket path so a closed connection never delays another request.
	defer func() { go func() { _ = closer.Close() }() }()

	stream, err := client.StreamSessionOperation(ctx)
	if err != nil {
		s.writeWebSocketError(connection, err)
		return
	}
	if err := stream.Send(sessionStreamOpenInput(sessionIdentity(run))); err != nil {
		s.writeWebSocketError(connection, err)
		return
	}
	opened, err := stream.Recv()
	if err != nil {
		s.writeWebSocketError(connection, err)
		return
	}
	if opened.GetOpened() == nil {
		s.writeWebSocketError(connection, errors.New("Session Runtime did not confirm the operation stream"))
		return
	}

	done := make(chan struct{})
	defer close(done)
	frames := readSessionConnectionFrames(connection, done)
	results := receiveSessionOperationEvents(ctx, stream)
	activeID := ""
	for {
		select {
		case result, ok := <-results:
			if !ok {
				s.writeWebSocketError(connection, errors.New("Session Runtime stream ended"))
				return
			}
			if result.err != nil {
				if result.err == io.EOF {
					s.writeWebSocketError(connection, errors.New("Session Runtime stream ended without a terminal event"))
				} else {
					s.writeWebSocketError(connection, result.err)
				}
				return
			}
			response, err := newSessionOperationEventResponse(result.event)
			if err != nil {
				s.writeWebSocketError(connection, err)
				return
			}
			encoded, err := json.Marshal(response)
			if err != nil || int64(len(encoded)) > s.maxResponseBodyBytes() {
				s.writeWebSocketError(connection, errors.New("gateway stream event exceeds configured limit"))
				return
			}
			if err := connection.WriteMessage(websocket.TextMessage, encoded); err != nil {
				return
			}
			if response.Completed != nil || response.Failed != nil {
				activeID = ""
			}
		case frame, ok := <-frames:
			if !ok {
				return
			}
			if frame.err != nil {
				s.closeWebSocket(connection, websocket.ClosePolicyViolation, "valid Session frame is required")
				return
			}
			switch frame.message.Type {
			case runextensionapi.SessionFrameTypeHeartbeat:
				if err := stream.Send(sessionStreamHeartbeatInput()); err != nil {
					s.writeWebSocketError(connection, err)
					return
				}
			case runextensionapi.SessionFrameTypeCancel:
				if activeID == "" {
					s.writeWebSocketError(connection, errors.New("no active Session operation to cancel"))
					continue
				}
				if frame.message.OperationID != activeID {
					s.closeWebSocket(connection, websocket.ClosePolicyViolation, "only cancellation of the active operation is allowed")
					return
				}
				if err := stream.Send(sessionStreamCancelInput(activeID)); err != nil {
					s.writeWebSocketError(connection, err)
					return
				}
			case runextensionapi.SessionFrameTypeSend:
				if activeID != "" {
					s.closeWebSocket(connection, websocket.ClosePolicyViolation, "only one Session operation may be active")
					return
				}
				operation, err := s.websocketOperation(frame.message.Operation)
				if err != nil {
					s.closeWebSocket(connection, websocket.ClosePolicyViolation, err.Error())
					return
				}
				operationID, err := sessionOperationID(frame.message.IdempotencyKey)
				if err != nil {
					s.closeWebSocket(connection, websocket.ClosePolicyViolation, err.Error())
					return
				}
				operation.Identity, operation.IdempotencyKey = sessionIdentity(run), operationID
				if err := stream.Send(sessionStreamSubmitInput(operation)); err != nil {
					s.writeWebSocketError(connection, err)
					return
				}
				activeID = operationID
			}
		}
	}
}

func sessionStreamOpenInput(identity *pb.SessionIdentity) *pb.SessionOperationInput {
	return &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Open{
		Open: &pb.SessionOperationOpen{Identity: identity},
	}}
}

func sessionStreamSubmitInput(request *pb.SessionOperationRequest) *pb.SessionOperationInput {
	return &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Submit{Submit: request}}
}

func sessionStreamCancelInput(operationID string) *pb.SessionOperationInput {
	return &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Cancel{
		Cancel: &pb.SessionOperationCancel{OperationId: operationID},
	}}
}

func sessionStreamHeartbeatInput() *pb.SessionOperationInput {
	return &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Heartbeat{
		Heartbeat: &pb.SessionOperationHeartbeat{},
	}}
}

var sessionOperationWebSocketUpgrader = websocket.Upgrader{
	CheckOrigin: sameOriginWebSocketRequest,
}

func sameOriginWebSocketRequest(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		// Non-browser clients normally omit Origin and authenticate with a bearer
		// token or client certificate during the HTTP upgrade request.
		return true
	}
	parsed, err := url.Parse(origin)
	return err == nil && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Host == r.Host
}

func (s *Server) websocketOperation(operation *runextensionapi.Operation) (*pb.SessionOperationRequest, error) {
	if operation == nil {
		return nil, errors.New("session operation is required")
	}
	encoded, err := json.Marshal(operation)
	if err != nil {
		return nil, fmt.Errorf("encode request: %w", err)
	}
	if int64(len(encoded)) > s.maxRequestBodyBytes() {
		return nil, errRequestBodyTooLarge
	}
	return sessionOperationRequest(operation)
}

func sessionOperationRequest(operation *runextensionapi.Operation) (*pb.SessionOperationRequest, error) {
	count := 0
	if operation.Command != nil {
		count++
	}
	if operation.WriteFile != nil {
		count++
	}
	if operation.CreateDirectory != nil {
		count++
	}
	if operation.DeleteFile != nil {
		count++
	}
	if operation.RenameFile != nil {
		count++
	}
	if count != 1 {
		return nil, errors.New("exactly one session operation is required")
	}
	if command := operation.Command; command != nil {
		return &pb.SessionOperationRequest{Operation: &pb.SessionOperationRequest_Command{Command: &pb.SessionCommand{
			Argv: command.Argv, Shell: command.Shell, WorkingDirectory: command.WorkingDirectory,
			Env: command.Env, Stdin: command.Stdin, TimeoutMillis: command.TimeoutMillis,
		}}}, nil
	}
	if write := operation.WriteFile; write != nil {
		return &pb.SessionOperationRequest{Operation: &pb.SessionOperationRequest_WriteFile{WriteFile: &pb.SessionFileWrite{
			Path: write.Path, Contents: write.Contents, CreateParents: write.CreateParents,
		}}}, nil
	}
	if create := operation.CreateDirectory; create != nil {
		return &pb.SessionOperationRequest{Operation: &pb.SessionOperationRequest_CreateDirectory{CreateDirectory: &pb.SessionDirectoryCreate{
			Path: create.Path,
		}}}, nil
	}
	if delete := operation.DeleteFile; delete != nil {
		return &pb.SessionOperationRequest{Operation: &pb.SessionOperationRequest_DeleteFile{DeleteFile: &pb.SessionFileDelete{
			Path: delete.Path, Recursive: delete.Recursive,
		}}}, nil
	}
	rename := operation.RenameFile
	return &pb.SessionOperationRequest{Operation: &pb.SessionOperationRequest_RenameFile{RenameFile: &pb.SessionFileRename{
		SourcePath: rename.SourcePath, DestinationPath: rename.DestinationPath, Overwrite: rename.Overwrite,
	}}}, nil
}

func (s *Server) writeWebSocketError(connection *websocket.Conn, err error) {
	_ = connection.WriteJSON(struct {
		Type  string `json:"type"`
		Error string `json:"error"`
	}{Type: "error", Error: status.Convert(err).Message()})
}

func (s *Server) closeWebSocket(connection *websocket.Conn, code int, message string) {
	_ = connection.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, message), time.Now().Add(time.Second))
}

func sessionOperationID(value string) (string, error) {
	if value == "" {
		bytes := make([]byte, 16)
		if _, err := rand.Read(bytes); err != nil {
			return "", fmt.Errorf("generate session operation ID: %w", err)
		}
		return hex.EncodeToString(bytes), nil
	}
	if len(value) > 128 {
		return "", errors.New("idempotency key exceeds 128 bytes")
	}
	for _, character := range value {
		if (character < 'a' || character > 'z') && (character < 'A' || character > 'Z') && (character < '0' || character > '9') && character != '-' && character != '_' && character != '.' {
			return "", errors.New("idempotency key contains unsupported characters")
		}
	}
	return value, nil
}

// listSessionFiles reads one bounded page of a Session Run's direct workspace
// children from the owning runtimed.
func (s *Server) listSessionFiles(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run) {
	request, err := sessionFileListRequest(r.URL.Query())
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	client, closer, err := s.runtimeClient(r.Context(), run)
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	defer closer.Close()
	request.Identity = sessionIdentity(run)
	response, err := client.ListSessionFiles(r.Context(), request)
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	entries := make([]runextensionapi.SessionFileInfo, 0, len(response.GetEntries()))
	for _, entry := range response.GetEntries() {
		entries = append(entries, runextensionapi.SessionFileInfo{Path: entry.GetPath(), Directory: entry.GetDirectory(), SizeBytes: entry.GetSizeBytes()})
	}
	s.writeJSON(w, http.StatusOK, runextensionapi.SessionFilePage{Entries: entries, NextPageToken: response.GetNextPageToken()})
}

func sessionFileListRequest(query url.Values) (*pb.ListSessionFilesRequest, error) {
	request := &pb.ListSessionFilesRequest{Path: query.Get("path"), PageToken: query.Get("pageToken")}
	if value := query.Get("limit"); value != "" {
		limit, err := strconv.ParseInt(value, 10, 32)
		if err != nil || limit <= 0 {
			return nil, errors.New("limit must be a positive integer")
		}
		request.Limit = int32(limit)
	}
	return request, nil
}

// readSessionFile reads one bounded workspace-relative file from the owning
// runtimed.
func (s *Server) readSessionFile(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run, path string) {
	maxBytes := int64(1 << 20)
	if value := r.URL.Query().Get("maxBytes"); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed <= 0 {
			s.writeError(w, http.StatusBadRequest, "maxBytes must be a positive integer")
			return
		}
		maxBytes = parsed
	}
	client, closer, err := s.runtimeClient(r.Context(), run)
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	defer closer.Close()
	response, err := client.ReadSessionFile(r.Context(), &pb.ReadSessionFileRequest{Identity: sessionIdentity(run), Path: path, MaxBytes: maxBytes})
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	s.writeJSON(w, http.StatusOK, runextensionapi.SessionFileContents{Contents: response.GetContents(), Truncated: response.GetTruncated()})
}

func (s *Server) runtimeClient(ctx context.Context, run *v1alpha1.Run) (pb.SessionRuntimeClient, io.Closer, error) {
	if s.Dialer == nil {
		return nil, nil, status.Error(codes.Unavailable, "Session Runtime dialer is not configured")
	}
	client, closer, err := s.Dialer.Dial(ctx, s.runtimeServiceAddress(run))
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "dial Runtime Service: %v", err)
	}
	return client, closer, nil
}

func (s *Server) functionClient(ctx context.Context, run *v1alpha1.Run) (pb.FunctionRuntimeClient, io.Closer, error) {
	client, closer, err := s.FunctionDialer.DialFunction(ctx, s.runtimeServiceAddress(run))
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "dial Runtime Service: %v", err)
	}
	return client, closer, nil
}

func (s *Server) runtimeServiceAddress(run *v1alpha1.Run) string {
	port := s.RuntimePort
	if port == 0 {
		port = defaultRuntimeServicePort
	}
	return fmt.Sprintf("runtime-%s.%s.svc:%d", run.Spec.Runtime, run.Namespace, port)
}

func (s *Server) functionInput(r *http.Request) ([]byte, error) {
	defer r.Body.Close()
	body := &io.LimitedReader{R: r.Body, N: s.maxRequestBodyBytes() + 1}
	input, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("read request: %w", err)
	}
	if body.N == 0 {
		return nil, errRequestBodyTooLarge
	}
	if !json.Valid(input) {
		return nil, errors.New("function input must be valid JSON")
	}
	return input, nil
}

func sessionIdentity(run *v1alpha1.Run) *pb.SessionIdentity {
	return &pb.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: run.Status.AssignedPodUID}
}

func (s *Server) maxRequestBodyBytes() int64 {
	if s.MaxRequestBodyBytes > 0 {
		return s.MaxRequestBodyBytes
	}
	return DefaultMaxRequestBodyBytes
}

func (s *Server) maxResponseBodyBytes() int64 {
	if s.MaxResponseBodyBytes > 0 {
		return s.MaxResponseBodyBytes
	}
	return DefaultMaxResponseBodyBytes
}

func (s *Server) methodNotAllowed(w http.ResponseWriter) {
	s.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
}

func (s *Server) endpointNotFound(w http.ResponseWriter) {
	s.writeError(w, http.StatusNotFound, "endpoint not found")
}

func (s *Server) writeGatewayError(w http.ResponseWriter, err error) {
	code := status.Code(err)
	httpStatus := http.StatusInternalServerError
	switch code {
	case codes.InvalidArgument:
		httpStatus = http.StatusBadRequest
	case codes.Unauthenticated:
		httpStatus = http.StatusUnauthorized
	case codes.PermissionDenied:
		httpStatus = http.StatusForbidden
	case codes.NotFound:
		httpStatus = http.StatusNotFound
	case codes.FailedPrecondition:
		httpStatus = http.StatusConflict
	case codes.ResourceExhausted:
		httpStatus = http.StatusTooManyRequests
	case codes.DeadlineExceeded:
		httpStatus = http.StatusGatewayTimeout
	case codes.Unavailable:
		httpStatus = http.StatusServiceUnavailable
	}
	s.writeError(w, httpStatus, status.Convert(err).Message())
}

func (s *Server) writeError(w http.ResponseWriter, httpStatus int, message string) {
	s.writeJSON(w, httpStatus, struct {
		Error string `json:"error"`
	}{Error: message})
}

func (s *Server) writeJSON(w http.ResponseWriter, httpStatus int, value any) {
	var response bytes.Buffer
	if err := json.NewEncoder(&response).Encode(value); err != nil {
		s.writeUnboundedError(w, http.StatusInternalServerError, "encode data-plane response")
		return
	}
	if int64(response.Len()) > s.maxResponseBodyBytes() {
		s.writeUnboundedError(w, http.StatusRequestEntityTooLarge, "data-plane response exceeds configured limit")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatus)
	_, _ = w.Write(response.Bytes())
}

func (s *Server) writeUnboundedError(w http.ResponseWriter, httpStatus int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatus)
	_, _ = w.Write([]byte(fmt.Sprintf("{\"error\":%q}\n", message)))
}

func newSessionStatusResponse(value *pb.SessionStatus) runextensionapi.SessionStatus {
	return runextensionapi.SessionStatus{State: value.GetState().String(), LastActivityUnixNano: value.GetLastActivityUnixNano(), FatalError: value.GetFatalError()}
}

func newSessionOperationEventResponse(value *pb.SessionOperationEvent) (runextensionapi.OperationEvent, error) {
	if value == nil || value.GetEvent() == nil || value.GetSequence() <= 0 {
		return runextensionapi.OperationEvent{}, errors.New("Runtime Server emitted an invalid Session event")
	}
	response := runextensionapi.OperationEvent{Sequence: value.GetSequence()}
	switch {
	case value.GetAccepted() != nil:
		response.Type = runextensionapi.OperationEventTypeAccepted
		response.Accepted = &runextensionapi.OperationAccepted{OperationID: value.GetAccepted().GetOperationId()}
	case value.GetOutput() != nil:
		output := value.GetOutput()
		response.Type = runextensionapi.OperationEventTypeOutput
		response.Output = &runextensionapi.OperationOutput{Stream: sessionOperationOutputStreamName(output.GetStream()), Data: output.GetData()}
	case value.GetProgress() != nil:
		progress := value.GetProgress()
		response.Type = runextensionapi.OperationEventTypeProgress
		response.Progress = &runextensionapi.OperationProgress{
			Kind:        sessionOperationProgressKindName(progress.GetKind()),
			Message:     progress.GetMessage(),
			ToolCallID:  progress.GetToolCallId(),
			ToolName:    progress.GetToolName(),
			Data:        progress.GetData(),
			ContentType: progress.GetContentType(),
		}
	case value.GetCompleted() != nil:
		response.Type = runextensionapi.OperationEventTypeCompleted
		completed := &runextensionapi.OperationCompleted{}
		if command := value.GetCompleted().GetCommand(); command != nil {
			completed.Command = &runextensionapi.CommandResult{
				ExitCode: command.GetExitCode(),
				Stdout:   command.GetStdout(),
				Stderr:   command.GetStderr(),
				TimedOut: command.GetTimedOut(),
			}
		}
		response.Completed = completed
	case value.GetFailed() != nil:
		failed := value.GetFailed()
		response.Type = runextensionapi.OperationEventTypeFailed
		response.Failed = &runextensionapi.OperationFailure{Code: failed.GetCode(), Message: failed.GetMessage()}
	default:
		return runextensionapi.OperationEvent{}, errors.New("Runtime Server emitted an unknown Session event")
	}
	return response, nil
}

func sessionOperationOutputStreamName(stream pb.SessionOperationOutputStream) string {
	switch stream {
	case pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDOUT:
		return "stdout"
	case pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDERR:
		return "stderr"
	default:
		return "unspecified"
	}
}

func sessionOperationProgressKindName(kind pb.SessionOperationProgressKind) string {
	switch kind {
	case pb.SessionOperationProgressKind_SESSION_OPERATION_PROGRESS_KIND_STATUS:
		return "status"
	case pb.SessionOperationProgressKind_SESSION_OPERATION_PROGRESS_KIND_TEXT_DELTA:
		return "text_delta"
	case pb.SessionOperationProgressKind_SESSION_OPERATION_PROGRESS_KIND_TOOL_CALL_STARTED:
		return "tool_call_started"
	case pb.SessionOperationProgressKind_SESSION_OPERATION_PROGRESS_KIND_TOOL_CALL_FINISHED:
		return "tool_call_finished"
	default:
		return "unspecified"
	}
}
