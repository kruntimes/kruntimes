package dataplane

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kruntimes/kruntimes/api/runextensionapi"
	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

func TestSessionFileListingUsesOwnerRuntime(t *testing.T) {
	run := readySessionRun()
	dialer := &fakeRuntimeDialer{client: &fakeSessionRuntimeClient{list: func(_ context.Context, request *pb.ListSessionFilesRequest) (*pb.ListSessionFilesResponse, error) {
		if request.GetIdentity().GetRunUid() != string(run.UID) || request.GetIdentity().GetAssignedPodUid() != run.Status.AssignedPodUID {
			t.Fatalf("identity = %#v", request.GetIdentity())
		}
		if request.GetPath() != "notes" || request.GetLimit() != 2 || request.GetPageToken() != "after-notes" {
			t.Fatalf("list request = %#v", request)
		}
		return &pb.ListSessionFilesResponse{
			Entries: []*pb.SessionFileInfo{
				{Path: "notes/a.txt", SizeBytes: 3},
				{Path: "notes/archive", Directory: true},
			},
			NextPageToken: "next-page",
		}, nil
	}}}
	server := &Server{Dialer: dialer}

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/apis/sessions.kruntimes.io/v1alpha1/namespaces/team-a/runs/shell/session/files?path=notes&limit=2&pageToken=after-notes", nil)
	server.ServeSessionFiles(response, request, run)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if dialer.address != "runtime-bash.team-a.svc:9093" {
		t.Fatalf("Runtime Service address = %q", dialer.address)
	}
	var listing struct {
		Entries []struct {
			Path      string `json:"path"`
			Directory bool   `json:"directory"`
			SizeBytes int64  `json:"sizeBytes"`
		} `json:"entries"`
		NextPageToken string `json:"nextPageToken"`
	}
	if err := json.NewDecoder(response.Body).Decode(&listing); err != nil {
		t.Fatalf("decode listing: %v", err)
	}
	if len(listing.Entries) != 2 || listing.Entries[0].Path != "notes/a.txt" || listing.Entries[0].SizeBytes != 3 || !listing.Entries[1].Directory || listing.NextPageToken != "next-page" {
		t.Fatalf("listing = %#v", listing)
	}
}

func TestSessionFileReadIsBoundedAndReturned(t *testing.T) {
	run := readySessionRun()
	dialer := &fakeRuntimeDialer{client: &fakeSessionRuntimeClient{read: func(_ context.Context, request *pb.ReadSessionFileRequest) (*pb.ReadSessionFileResponse, error) {
		if request.GetPath() != "artifacts/test/output.log" || request.GetMaxBytes() != 64 {
			t.Fatalf("read request = %#v", request)
		}
		return &pb.ReadSessionFileResponse{Contents: []byte("done\n"), Truncated: true}, nil
	}}}
	server := &Server{Dialer: dialer}

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/apis/sessions.kruntimes.io/v1alpha1/namespaces/team-a/runs/shell/session/files/artifacts/test/output.log?maxBytes=64", nil)
	server.ServeSessionFile(response, request, run, "artifacts/test/output.log")

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	var read struct {
		Contents  []byte `json:"contents"`
		Truncated bool   `json:"truncated"`
	}
	if err := json.NewDecoder(response.Body).Decode(&read); err != nil {
		t.Fatalf("decode read: %v", err)
	}
	if string(read.Contents) != "done\n" || !read.Truncated {
		t.Fatalf("read = %#v", read)
	}
}

func TestSessionFileErrorsUseDataPlaneStatus(t *testing.T) {
	run := readySessionRun()
	for _, test := range []struct {
		name string
		err  error
		want int
	}{
		{name: "not found", err: status.Error(codes.NotFound, "file not found"), want: http.StatusNotFound},
		{name: "failed precondition", err: status.Error(codes.FailedPrecondition, "Session is not active"), want: http.StatusConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			dialer := &fakeRuntimeDialer{client: &fakeSessionRuntimeClient{read: func(context.Context, *pb.ReadSessionFileRequest) (*pb.ReadSessionFileResponse, error) {
				return nil, test.err
			}}}
			server := &Server{Dialer: dialer}
			response := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, "/apis/sessions.kruntimes.io/v1alpha1/namespaces/team-a/runs/shell/session/files/notes/a.txt", nil)
			server.ServeSessionFile(response, request, run, "notes/a.txt")
			if response.Code != test.want {
				t.Fatalf("status = %d, want %d", response.Code, test.want)
			}
			var apiError struct {
				Error string `json:"error"`
			}
			if err := json.NewDecoder(response.Body).Decode(&apiError); err != nil {
				t.Fatalf("decode error: %v", err)
			}
			if apiError.Error != status.Convert(test.err).Message() {
				t.Fatalf("error = %q", apiError.Error)
			}
		})
	}
}

func TestSessionFileRejectsInvalidMaxBytes(t *testing.T) {
	server := &Server{}
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/apis/sessions.kruntimes.io/v1alpha1/namespaces/team-a/runs/shell/session/files/notes/a.txt?maxBytes=0", nil)
	server.ServeSessionFile(response, request, readySessionRun(), "notes/a.txt")
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", response.Code)
	}
}

func TestSessionFileRoutesRejectNonGet(t *testing.T) {
	run := readySessionRun()
	for _, path := range []string{"notes/a.txt", ""} {
		response := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/apis/sessions.kruntimes.io/v1alpha1/namespaces/team-a/runs/shell/session/files/notes/a.txt", nil)
		if path == "" {
			request = httptest.NewRequest(http.MethodPost, "/apis/sessions.kruntimes.io/v1alpha1/namespaces/team-a/runs/shell/session/files", nil)
		}
		if path == "" {
			(&Server{}).ServeSessionFiles(response, request, run)
		} else {
			(&Server{}).ServeSessionFile(response, request, run, path)
		}
		if response.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", response.Code)
		}
	}
}

func readySessionRun() *v1alpha1.Run {
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "shell", Namespace: "team-a", UID: "run-uid"},
		Spec:       v1alpha1.RunSpec{Runtime: "bash", Mode: v1alpha1.RunMode{Session: &v1alpha1.RunSessionMode{}}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunReady, AssignedPodUID: "pod-uid"},
	}
}

type fakeRuntimeDialer struct {
	address         string
	client          pb.SessionRuntimeClient
	functionAddress string
	functionClient  pb.FunctionRuntimeClient
}

func (d *fakeRuntimeDialer) Dial(_ context.Context, address string) (pb.SessionRuntimeClient, io.Closer, error) {
	d.address = address
	return d.client, io.NopCloser(strings.NewReader("")), nil
}

func (d *fakeRuntimeDialer) DialFunction(_ context.Context, address string) (pb.FunctionRuntimeClient, io.Closer, error) {
	d.functionAddress = address
	return d.functionClient, io.NopCloser(strings.NewReader("")), nil
}

type fakeSessionRuntimeClient struct {
	pb.SessionRuntimeClient
	list   func(context.Context, *pb.ListSessionFilesRequest) (*pb.ListSessionFilesResponse, error)
	read   func(context.Context, *pb.ReadSessionFileRequest) (*pb.ReadSessionFileResponse, error)
	stream func(context.Context) (grpc.BidiStreamingClient[pb.SessionOperationInput, pb.SessionOperationEvent], error)
}

func (c *fakeSessionRuntimeClient) StreamSessionOperation(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.SessionOperationInput, pb.SessionOperationEvent], error) {
	if c.stream == nil {
		return nil, status.Error(codes.Unimplemented, "StreamSessionOperation")
	}
	return c.stream(ctx)
}

func (c *fakeSessionRuntimeClient) ListSessionFiles(ctx context.Context, request *pb.ListSessionFilesRequest, _ ...grpc.CallOption) (*pb.ListSessionFilesResponse, error) {
	if c.list == nil {
		return nil, status.Error(codes.Unimplemented, "ListSessionFiles")
	}
	return c.list(ctx, request)
}

func (c *fakeSessionRuntimeClient) ReadSessionFile(ctx context.Context, request *pb.ReadSessionFileRequest, _ ...grpc.CallOption) (*pb.ReadSessionFileResponse, error) {
	if c.read == nil {
		return nil, status.Error(codes.Unimplemented, "ReadSessionFile")
	}
	return c.read(ctx, request)
}

func TestStreamSessionForwardsDuplexFrames(t *testing.T) {
	run := readySessionRun()
	received := make(chan *pb.SessionOperationInput, 8)
	events := make(chan *pb.SessionOperationEvent, 8)
	heartbeats := make(chan struct{}, 4)
	streamCtx, cancelStream := context.WithCancel(t.Context())
	defer cancelStream()
	go func() {
		for {
			select {
			case input := <-received:
				switch {
				case input.GetOpen() != nil:
					events <- &pb.SessionOperationEvent{Event: &pb.SessionOperationEvent_Opened{Opened: &pb.SessionOperationOpened{}}}
				case input.GetSubmit() != nil:
					if command := input.GetSubmit().GetCommand(); command == nil || command.GetShell() != "printf hi" {
						t.Errorf("submit command = %#v, want shell printf hi", command)
					}
					operationID := input.GetSubmit().GetIdempotencyKey()
					events <- &pb.SessionOperationEvent{Sequence: 1, OperationId: operationID, Event: &pb.SessionOperationEvent_Accepted{Accepted: &pb.SessionOperationAccepted{OperationId: operationID}}}
					events <- &pb.SessionOperationEvent{Sequence: 2, OperationId: operationID, Event: &pb.SessionOperationEvent_Output{Output: &pb.SessionOperationOutput{Stream: pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDOUT, Data: []byte("hi\n")}}}
					events <- &pb.SessionOperationEvent{Sequence: 3, OperationId: operationID, Event: &pb.SessionOperationEvent_Completed{Completed: &pb.SessionOperationResult{Command: &pb.SessionCommandResult{ExitCode: 0}}}}
				case input.GetHeartbeat() != nil:
					heartbeats <- struct{}{}
				}
			case <-streamCtx.Done():
				return
			}
		}
	}()
	dialer := &fakeRuntimeDialer{client: &fakeSessionRuntimeClient{stream: func(ctx context.Context) (grpc.BidiStreamingClient[pb.SessionOperationInput, pb.SessionOperationEvent], error) {
		return &dataplaneSessionStream{ctx: ctx, received: received, events: events}, nil
	}}}
	server := &Server{Dialer: dialer}
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		server.StreamSession(w, r, run)
	}))
	defer httpServer.Close()
	connection, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(httpServer.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial Session WebSocket: %v", err)
	}
	defer func() { _ = connection.Close() }()
	if err := connection.WriteJSON(map[string]any{
		"type":      "send",
		"operation": map[string]any{"command": map[string]any{"shell": "printf hi"}},
	}); err != nil {
		t.Fatalf("send Session operation: %v", err)
	}
	var responses []runextensionapi.OperationEvent
	for len(responses) < 3 {
		var event runextensionapi.OperationEvent
		if err := connection.ReadJSON(&event); err != nil {
			t.Fatalf("read Session event: %v", err)
		}
		responses = append(responses, event)
	}
	if responses[0].Type != runextensionapi.OperationEventTypeAccepted || responses[0].Accepted == nil || responses[0].Accepted.OperationID == "" {
		t.Fatalf("Session accepted event = %#v", responses[0])
	}
	if responses[1].Type != runextensionapi.OperationEventTypeOutput || responses[1].Output == nil || responses[1].Output.Stream != "stdout" || string(responses[1].Output.Data) != "hi\n" {
		t.Fatalf("Session output event = %#v", responses[1])
	}
	if responses[2].Type != runextensionapi.OperationEventTypeCompleted || responses[2].Completed == nil || responses[2].Completed.Command == nil || responses[2].Completed.Command.ExitCode != 0 {
		t.Fatalf("Session completed event = %#v", responses[2])
	}
	if err := connection.WriteJSON(map[string]any{"type": "heartbeat"}); err != nil {
		t.Fatalf("send Session heartbeat: %v", err)
	}
	select {
	case <-heartbeats:
	case <-time.After(5 * time.Second):
		t.Fatal("Session heartbeat was not forwarded over the duplex stream")
	}
}

type dataplaneSessionStream struct {
	ctx      context.Context
	received chan *pb.SessionOperationInput
	events   chan *pb.SessionOperationEvent
}

func (s *dataplaneSessionStream) Send(input *pb.SessionOperationInput) error {
	select {
	case s.received <- input:
		return nil
	case <-s.ctx.Done():
		return io.EOF
	}
}

func (s *dataplaneSessionStream) Recv() (*pb.SessionOperationEvent, error) {
	select {
	case event := <-s.events:
		return event, nil
	case <-s.ctx.Done():
		return nil, io.EOF
	}
}

func (*dataplaneSessionStream) Header() (metadata.MD, error) { return nil, nil }
func (*dataplaneSessionStream) Trailer() metadata.MD         { return nil }
func (*dataplaneSessionStream) CloseSend() error             { return nil }
func (s *dataplaneSessionStream) Context() context.Context   { return s.ctx }
func (*dataplaneSessionStream) SendMsg(any) error            { return nil }
func (*dataplaneSessionStream) RecvMsg(any) error            { return io.EOF }

func TestFunctionInvokeForwardsInputAndResponse(t *testing.T) {
	run := readyFunctionRun()
	dialer := &fakeRuntimeDialer{functionClient: &fakeFunctionRuntimeClient{invoke: func(_ context.Context, request *pb.InvokeFunctionRequest) (*pb.InvokeFunctionResponse, error) {
		if request.GetRegistration().GetRunUid() != string(run.UID) {
			t.Fatalf("registration = %#v", request.GetRegistration())
		}
		if request.GetInvocationId() != "inv-1" || request.GetContentType() != "application/json" || string(request.GetInput()) != `{"payload":true}` {
			t.Fatalf("invoke request = %#v", request)
		}
		return &pb.InvokeFunctionResponse{InvocationId: "inv-1", Output: []byte("done"), ContentType: "text/plain"}, nil
	}}}
	server := &Server{FunctionDialer: dialer}

	request := httptest.NewRequest(http.MethodPost, "/apis/functions.kruntimes.io/v1alpha1/namespaces/team-a/runs/handler/function", strings.NewReader(`{"payload":true}`))
	request.Header.Set("X-Kruntime-Invocation-ID", "inv-1")
	response := httptest.NewRecorder()
	server.ServeFunction(response, request, run)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if dialer.functionAddress != "runtime-bash.team-a.svc:9093" {
		t.Fatalf("Runtime Service address = %q", dialer.functionAddress)
	}
	var invoked struct {
		InvocationID string `json:"invocationId"`
		Output       []byte `json:"output"`
		ContentType  string `json:"contentType"`
	}
	if err := json.NewDecoder(response.Body).Decode(&invoked); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if invoked.InvocationID != "inv-1" || string(invoked.Output) != "done" || invoked.ContentType != "text/plain" {
		t.Fatalf("response = %#v", invoked)
	}
}

func TestFunctionInvokeRejectsInvalidInput(t *testing.T) {
	run := readyFunctionRun()
	for _, test := range []struct {
		name string
		body string
		code int
	}{
		{name: "invalid JSON", body: "not-json", code: http.StatusBadRequest},
		{name: "oversized", body: `{"payload":true}`, code: http.StatusRequestEntityTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := &Server{FunctionDialer: &fakeRuntimeDialer{}}
			if test.name == "oversized" {
				server.MaxRequestBodyBytes = 8
			}
			request := httptest.NewRequest(http.MethodPost, "/apis/functions.kruntimes.io/v1alpha1/namespaces/team-a/runs/handler/function", strings.NewReader(test.body))
			response := httptest.NewRecorder()
			server.ServeFunction(response, request, run)
			if response.Code != test.code {
				t.Fatalf("status = %d, want %d", response.Code, test.code)
			}
		})
	}
}

func TestFunctionInvokeRequiresReadyFunctionRun(t *testing.T) {
	run := readyFunctionRun()
	run.Status.Phase = v1alpha1.RunScheduled
	request := httptest.NewRequest(http.MethodPost, "/apis/functions.kruntimes.io/v1alpha1/namespaces/team-a/runs/handler/function", strings.NewReader(`{}`))
	response := httptest.NewRecorder()
	(&Server{FunctionDialer: &fakeRuntimeDialer{}}).ServeFunction(response, request, run)
	if response.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", response.Code)
	}
}

func TestFunctionInvokeRejectsNonPost(t *testing.T) {
	run := readyFunctionRun()
	request := httptest.NewRequest(http.MethodGet, "/apis/functions.kruntimes.io/v1alpha1/namespaces/team-a/runs/handler/function", nil)
	response := httptest.NewRecorder()
	(&Server{}).ServeFunction(response, request, run)
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", response.Code)
	}
}

func readyFunctionRun() *v1alpha1.Run {
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "handler", Namespace: "team-a", UID: "function-uid"},
		Spec:       v1alpha1.RunSpec{Runtime: "bash", Mode: v1alpha1.RunMode{Function: &v1alpha1.RunFunctionMode{Handler: "handler.invoke"}}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunReady, AssignedPodUID: "pod-uid"},
	}
}

type fakeFunctionRuntimeClient struct {
	pb.FunctionRuntimeClient
	invoke func(context.Context, *pb.InvokeFunctionRequest) (*pb.InvokeFunctionResponse, error)
}

func (c *fakeFunctionRuntimeClient) InvokeFunction(ctx context.Context, request *pb.InvokeFunctionRequest, _ ...grpc.CallOption) (*pb.InvokeFunctionResponse, error) {
	if c.invoke == nil {
		return nil, status.Error(codes.Unimplemented, "InvokeFunction")
	}
	return c.invoke(ctx, request)
}
