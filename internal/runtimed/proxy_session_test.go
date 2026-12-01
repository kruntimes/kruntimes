package runtimed

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
	"github.com/kruntimes/kruntimes/internal/runtimed/session"
)

func TestSessionRuntimeProxyStreamsOrderedEventsForOwner(t *testing.T) {
	run := proxySessionRun("session-run", "bash", "pod-a", "pod-a-uid")
	reader := newSessionProxyReader(t, run)
	runtimeInputs := make(chan *pb.SessionOperationInput, 8)
	runtimeEvents := make(chan *pb.SessionOperationEvent, 8)
	local := &sessionRuntimeClient{stream: func(ctx context.Context) (grpc.BidiStreamingClient[pb.SessionOperationInput, pb.SessionOperationEvent], error) {
		return &fakeSessionBidiStream{ctx: ctx, inputs: runtimeInputs, events: runtimeEvents}, nil
	}}
	proxy := newSessionRuntimeProxy(reader, reader, local, run.Namespace, "bash", "pod-a", "9093", session.NewOperationQueue(0, 0))
	var output synchronizedBuffer
	proxy.logWriter = &output
	serverCtx, cancelServer := context.WithCancel(t.Context())
	defer cancelServer()
	server := &fakeSessionOperationServer{
		ctx:    serverCtx,
		inputs: make(chan *pb.SessionOperationInput, 8),
		events: make(chan *pb.SessionOperationEvent, 16),
	}
	done := make(chan error, 1)
	go func() { done <- proxy.StreamSessionOperation(server) }()

	server.inputs <- &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Open{Open: &pb.SessionOperationOpen{
		Identity: &pb.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: "pod-a-uid"},
	}}}
	if open := <-runtimeInputs; open.GetOpen() == nil {
		t.Fatalf("runtime input = %#v, want open", open)
	}
	runtimeEvents <- &pb.SessionOperationEvent{Event: &pb.SessionOperationEvent_Opened{Opened: &pb.SessionOperationOpened{}}}
	if event := <-server.events; event.GetOpened() == nil {
		t.Fatalf("first external event = %#v, want opened", event)
	}
	if heartbeat := <-runtimeInputs; heartbeat.GetHeartbeat() == nil {
		t.Fatalf("runtime input = %#v, want heartbeat after open", heartbeat)
	}

	server.inputs <- &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Submit{Submit: &pb.SessionOperationRequest{
		Identity:       &pb.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: "pod-a-uid"},
		IdempotencyKey: "stream-test",
		Operation:      &pb.SessionOperationRequest_Command{Command: &pb.SessionCommand{Argv: []string{"echo", "done"}}},
	}}}
	submit := <-runtimeInputs
	if submit.GetSubmit().GetIdempotencyKey() != "stream-test" {
		t.Fatalf("runtime submit = %#v", submit)
	}
	runtimeEvents <- &pb.SessionOperationEvent{
		OperationId: "stream-test",
		Event:       &pb.SessionOperationEvent_Progress{Progress: &pb.SessionOperationProgress{Kind: pb.SessionOperationProgressKind_SESSION_OPERATION_PROGRESS_KIND_STATUS, Message: "running"}},
	}
	runtimeEvents <- &pb.SessionOperationEvent{
		OperationId: "stream-test",
		Event:       &pb.SessionOperationEvent_Completed{Completed: &pb.SessionOperationResult{Command: &pb.SessionCommandResult{ExitCode: 0, Stdout: []byte("done\n")}}},
	}

	var events []*pb.SessionOperationEvent
	for len(events) < 3 {
		select {
		case event := <-server.events:
			events = append(events, event)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for events; got %#v", events)
		}
	}
	for index, event := range events {
		if want := int64(index + 1); event.GetSequence() != want {
			t.Fatalf("event %d sequence = %d, want %d", index, event.GetSequence(), want)
		}
		if event.GetOperationId() != "stream-test" {
			t.Fatalf("event %d operation ID = %q, want stream-test", index, event.GetOperationId())
		}
	}
	if events[0].GetAccepted() == nil || events[1].GetProgress().GetMessage() != "running" || string(events[2].GetCompleted().GetCommand().GetStdout()) != "done\n" {
		t.Fatalf("events = %#v", events)
	}

	cancelServer()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StreamSessionOperation() error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StreamSessionOperation did not return after the stream closed")
	}
	// The operation goroutine emits its audit log after the terminal event, so
	// wait for it before reading the shared log buffer.
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(output.String(), `"audit"`) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	lines := decodeSessionLogLines(t, output.String())
	if len(lines) != 2 || lines[0].Stream != "stdout" || lines[0].Message != "done" || lines[1].Stream != "audit" {
		t.Fatalf("streaming operation logs = %#v", lines)
	}
}

func TestNewSessionRuntimeProxyRetainsInjectedQueue(t *testing.T) {
	run := proxySessionRun("session-run", "bash", "pod-a", "pod-a-uid")
	reader := newSessionProxyReader(t, run)
	queue := session.NewOperationQueue(0, 0)
	proxy := newSessionRuntimeProxy(reader, reader, &sessionRuntimeClient{}, run.Namespace, "bash", "pod-a", "9093", queue)
	if proxy.operationQueue != queue {
		t.Fatal("proxy did not retain the injected queue")
	}
}

func TestSessionRuntimeProxyForwardsDuplexStreamToOwner(t *testing.T) {
	run := proxySessionRun("session-run", "bash", "pod-b", "pod-b-uid")
	owner := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-b",
			Namespace: run.Namespace,
			UID:       types.UID("pod-b-uid"),
			Labels:    map[string]string{"runtime": "bash"},
		},
		Status: corev1.PodStatus{PodIP: "10.0.0.2"},
	}
	reader := newSessionProxyReader(t, run, owner)
	peerInputs := make(chan *pb.SessionOperationInput, 8)
	peerEvents := make(chan *pb.SessionOperationEvent, 8)
	proxy := newSessionRuntimeProxy(reader, reader, &sessionRuntimeClient{}, run.Namespace, "bash", "pod-a", "9093", session.NewOperationQueue(0, 0))
	proxy.dialPeer = func(ctx context.Context, address string) (pb.SessionRuntimeClient, io.Closer, error) {
		if address != net.JoinHostPort(owner.Status.PodIP, "9093") {
			t.Fatalf("peer address = %q", address)
		}
		return &sessionRuntimeClient{stream: func(streamCtx context.Context) (grpc.BidiStreamingClient[pb.SessionOperationInput, pb.SessionOperationEvent], error) {
			values, _ := metadata.FromOutgoingContext(streamCtx)
			if len(values.Get(sessionForwardedMetadataKey)) == 0 {
				t.Fatal("missing forwarding marker")
			}
			return &fakeSessionBidiStream{ctx: streamCtx, inputs: peerInputs, events: peerEvents}, nil
		}}, nopCloser{}, nil
	}
	serverCtx, cancelServer := context.WithCancel(t.Context())
	defer cancelServer()
	server := &fakeSessionOperationServer{
		ctx:    serverCtx,
		inputs: make(chan *pb.SessionOperationInput, 8),
		events: make(chan *pb.SessionOperationEvent, 16),
	}
	done := make(chan error, 1)
	go func() { done <- proxy.StreamSessionOperation(server) }()

	identity := &pb.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: "pod-b-uid"}
	server.inputs <- &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Open{Open: &pb.SessionOperationOpen{Identity: identity}}}
	if input := <-peerInputs; input.GetOpen() == nil {
		t.Fatalf("peer input = %#v, want open", input)
	}
	peerEvents <- &pb.SessionOperationEvent{Event: &pb.SessionOperationEvent_Opened{Opened: &pb.SessionOperationOpened{}}}
	if event := <-server.events; event.GetOpened() == nil {
		t.Fatalf("external event = %#v, want opened", event)
	}

	server.inputs <- &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Submit{Submit: &pb.SessionOperationRequest{
		Identity:       identity,
		IdempotencyKey: "forwarded",
		Operation:      &pb.SessionOperationRequest_Command{Command: &pb.SessionCommand{Argv: []string{"true"}}},
	}}}
	if input := <-peerInputs; input.GetSubmit().GetIdempotencyKey() != "forwarded" {
		t.Fatalf("peer submit = %#v", input)
	}
	peerEvents <- &pb.SessionOperationEvent{Sequence: 1, OperationId: "forwarded", Event: &pb.SessionOperationEvent_Accepted{Accepted: &pb.SessionOperationAccepted{OperationId: "forwarded"}}}
	peerEvents <- &pb.SessionOperationEvent{Sequence: 2, OperationId: "forwarded", Event: &pb.SessionOperationEvent_Completed{Completed: &pb.SessionOperationResult{}}}
	for range 2 {
		if event := <-server.events; event.GetAccepted() == nil && event.GetCompleted() == nil {
			t.Fatalf("external event = %#v", event)
		}
	}
	cancelServer()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("forwarding StreamSessionOperation did not return")
	}
}

func TestAttachDeletedSessionOperationReturnsNotFound(t *testing.T) {
	store := session.NewOperationStore(session.NewMemoryJournalBackend(), session.JournalRetention{})
	proxy := &sessionRuntimeProxy{operationStore: store}
	run := proxySessionRun("attach-run", "bash", "pod-a", "pod-a-uid")
	err := proxy.attachSessionOperation(t.Context(), run, "deleted", 0, func(*pb.SessionOperationEvent) error {
		return nil
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("attachSessionOperation() code = %s, want NotFound (err %v)", status.Code(err), err)
	}
}

func TestSessionRuntimeProxyPreservesFilePageFields(t *testing.T) {
	run := proxySessionRun("session-run", "bash", "pod-a", "pod-a-uid")
	reader := newSessionProxyReader(t, run)
	local := &sessionRuntimeClient{list: func(_ context.Context, request *pb.ListSessionFilesRequest) (*pb.ListSessionFilesResponse, error) {
		if request.GetPath() != "notes" || request.GetLimit() != 2 || request.GetPageToken() != "after-notes" {
			t.Fatalf("list request = %#v", request)
		}
		return &pb.ListSessionFilesResponse{NextPageToken: "next-notes"}, nil
	}}
	proxy := newSessionRuntimeProxy(reader, reader, local, run.Namespace, "bash", "pod-a", "9093", session.NewOperationQueue(0, 0))

	response, err := proxy.ListSessionFiles(t.Context(), &pb.ListSessionFilesRequest{
		Identity:  &pb.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: "pod-a-uid"},
		Path:      "notes",
		Limit:     2,
		PageToken: "after-notes",
	})
	if err != nil {
		t.Fatalf("ListSessionFiles() error = %v", err)
	}
	if response.GetNextPageToken() != "next-notes" {
		t.Fatalf("next page token = %q, want next-notes", response.GetNextPageToken())
	}
}

type synchronizedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *synchronizedBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(data)
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func decodeSessionLogLines(t *testing.T, output string) []executionLogLine {
	t.Helper()
	var lines []executionLogLine
	for _, raw := range strings.Split(strings.TrimSuffix(output, "\n"), "\n") {
		var line executionLogLine
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("decode log line %q: %v", raw, err)
		}
		lines = append(lines, line)
	}
	return lines
}

func TestSessionRuntimeProxyRejectsOwnerFromAnotherRuntime(t *testing.T) {
	run := proxySessionRun("session-run", "bash", "pod-b", "pod-b-uid")
	owner := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-b",
			Namespace: run.Namespace,
			UID:       types.UID("pod-b-uid"),
			Labels:    map[string]string{"runtime": "python"},
		},
		Status: corev1.PodStatus{PodIP: "10.0.0.2"},
	}
	reader := newSessionProxyReader(t, run, owner)
	proxy := newSessionRuntimeProxy(reader, reader, &sessionRuntimeClient{}, run.Namespace, "bash", "pod-a", "9093", session.NewOperationQueue(0, 0))
	proxy.dialPeer = func(context.Context, string) (pb.SessionRuntimeClient, io.Closer, error) {
		t.Fatal("dialPeer must not be called for a different Runtime")
		return nil, nil, nil
	}

	_, err := proxy.GetSessionStatus(t.Context(), &pb.GetSessionStatusRequest{
		Identity: &pb.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: "pod-b-uid"},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("GetSessionStatus() code = %s, want %s", status.Code(err), codes.Unavailable)
	}
}

func TestSessionRuntimeProxyRejectsStaleAssignment(t *testing.T) {
	run := proxySessionRun("session-run", "bash", "pod-a", "pod-a-uid")
	reader := newSessionProxyReader(t, run)
	proxy := newSessionRuntimeProxy(reader, reader, &sessionRuntimeClient{}, run.Namespace, "bash", "pod-a", "9093", session.NewOperationQueue(0, 0))

	_, err := proxy.GetSessionStatus(t.Context(), &pb.GetSessionStatusRequest{
		Identity: &pb.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: "old-pod-uid"},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("GetSessionStatus() code = %s, want %s", status.Code(err), codes.FailedPrecondition)
	}
}

func proxySessionRun(name, runtimeName, podName, podUID string) *v1alpha1.Run {
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name + "-uid")},
		Spec: v1alpha1.RunSpec{
			Runtime: runtimeName,
			Mode:    v1alpha1.RunMode{Session: &v1alpha1.RunSessionMode{}},
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunReady, AssignedPod: podName, AssignedPodUID: podUID},
	}
}

func newSessionProxyReader(t *testing.T, objects ...runtime.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add kruntimes scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&v1alpha1.Run{}, runtimeRunIndexField, func(object client.Object) []string {
			run, ok := object.(*v1alpha1.Run)
			if !ok || run.Spec.Runtime == "" {
				return nil
			}
			return []string{run.Spec.Runtime}
		}).
		WithRuntimeObjects(objects...).
		Build()
}

type sessionRuntimeClient struct {
	stream func(context.Context) (grpc.BidiStreamingClient[pb.SessionOperationInput, pb.SessionOperationEvent], error)
	list   func(context.Context, *pb.ListSessionFilesRequest) (*pb.ListSessionFilesResponse, error)
}

func (c *sessionRuntimeClient) RegisterSession(context.Context, *pb.RegisterSessionRequest, ...grpc.CallOption) (*pb.SessionStatus, error) {
	return nil, status.Error(codes.Unimplemented, "RegisterSession")
}

func (c *sessionRuntimeClient) GetSessionStatus(context.Context, *pb.GetSessionStatusRequest, ...grpc.CallOption) (*pb.SessionStatus, error) {
	return nil, status.Error(codes.Unimplemented, "GetSessionStatus")
}

func (c *sessionRuntimeClient) StreamSessionOperation(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[pb.SessionOperationInput, pb.SessionOperationEvent], error) {
	if c.stream != nil {
		return c.stream(ctx)
	}
	return nil, status.Error(codes.Unimplemented, "StreamSessionOperation")
}

func (c *sessionRuntimeClient) ReadSessionFile(context.Context, *pb.ReadSessionFileRequest, ...grpc.CallOption) (*pb.ReadSessionFileResponse, error) {
	return nil, status.Error(codes.Unimplemented, "ReadSessionFile")
}

func (c *sessionRuntimeClient) ListSessionFiles(ctx context.Context, request *pb.ListSessionFilesRequest, _ ...grpc.CallOption) (*pb.ListSessionFilesResponse, error) {
	if c.list != nil {
		return c.list(ctx, request)
	}
	return nil, status.Error(codes.Unimplemented, "ListSessionFiles")
}

func (c *sessionRuntimeClient) CloseSession(context.Context, *pb.CloseSessionRequest, ...grpc.CallOption) (*pb.CloseSessionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "CloseSession")
}

type fakeSessionBidiStream struct {
	ctx    context.Context
	inputs chan *pb.SessionOperationInput
	events chan *pb.SessionOperationEvent
}

func (s *fakeSessionBidiStream) Send(input *pb.SessionOperationInput) error {
	select {
	case s.inputs <- input:
		return nil
	case <-s.ctx.Done():
		return io.EOF
	}
}

func (s *fakeSessionBidiStream) Recv() (*pb.SessionOperationEvent, error) {
	select {
	case event := <-s.events:
		return event, nil
	case <-s.ctx.Done():
		return nil, io.EOF
	}
}

func (*fakeSessionBidiStream) Header() (metadata.MD, error) { return nil, nil }
func (*fakeSessionBidiStream) Trailer() metadata.MD         { return nil }
func (*fakeSessionBidiStream) CloseSend() error             { return nil }
func (s *fakeSessionBidiStream) Context() context.Context   { return s.ctx }
func (*fakeSessionBidiStream) SendMsg(any) error            { return nil }
func (*fakeSessionBidiStream) RecvMsg(any) error            { return io.EOF }

type fakeSessionOperationServer struct {
	ctx    context.Context
	inputs chan *pb.SessionOperationInput
	events chan *pb.SessionOperationEvent
}

func (s *fakeSessionOperationServer) Send(event *pb.SessionOperationEvent) error {
	select {
	case s.events <- event:
		return nil
	case <-s.ctx.Done():
		return io.EOF
	}
}

func (s *fakeSessionOperationServer) Recv() (*pb.SessionOperationInput, error) {
	select {
	case input := <-s.inputs:
		return input, nil
	case <-s.ctx.Done():
		return nil, io.EOF
	}
}

func (s *fakeSessionOperationServer) SetHeader(metadata.MD) error  { return nil }
func (s *fakeSessionOperationServer) SendHeader(metadata.MD) error { return nil }
func (s *fakeSessionOperationServer) SetTrailer(metadata.MD)       {}
func (s *fakeSessionOperationServer) Context() context.Context     { return s.ctx }
func (*fakeSessionOperationServer) SendMsg(any) error              { return nil }
func (*fakeSessionOperationServer) RecvMsg(any) error              { return io.EOF }

func TestForwardedRecognizesIncomingMarker(t *testing.T) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(sessionForwardedMetadataKey, "true"))
	if !forwarded(ctx) {
		t.Fatal("forwarded() = false, want true")
	}
}

func TestRuntimePeerTargetUsesPassthroughResolver(t *testing.T) {
	address := net.JoinHostPort("10.0.0.2", "9093")
	if got, want := runtimePeerTarget(address), "passthrough:///"+address; got != want {
		t.Fatalf("runtimePeerTarget(%q) = %q, want %q", address, got, want)
	}
}

func TestFunctionRuntimeProxyResolvesOwnerRegistration(t *testing.T) {
	setTestWorkspace(t)
	run := proxyFunctionRun("function-run", "bash", "pod-a", "pod-a-uid")
	var logs bytes.Buffer
	controller := &Controller{PodName: "pod-a", ExecutionLogWriter: &logs}
	registration := &pb.FunctionRegistration{RunUid: string(run.UID), RegistrationId: "private-registration"}
	ar := newActiveRun(run, time.Now())
	ar.finishFunctionRegistration(registration, nil)
	controller.activeRuns.Store(string(run.UID), ar)
	local := &functionRuntimeClient{invoke: func(_ context.Context, request *pb.InvokeFunctionRequest) (*pb.InvokeFunctionResponse, error) {
		if request.GetRegistration().GetRegistrationId() != "private-registration" || request.GetRegistration().GetRunUid() != string(run.UID) {
			t.Fatalf("local request registration = %#v", request.GetRegistration())
		}
		if err := os.MkdirAll(filepath.Dir(ar.outputPath), 0o755); err != nil {
			t.Fatalf("create outputs directory: %v", err)
		}
		if err := os.WriteFile(ar.outputPath, []byte("from-file=value\n"), 0o600); err != nil {
			t.Fatalf("write invocation outputs: %v", err)
		}
		return &pb.InvokeFunctionResponse{InvocationId: request.GetInvocationId(), Output: request.GetInput(), Outputs: map[string]string{"from-adapter": "value"}}, nil
	}}
	reader := newSessionProxyReader(t, run)
	proxy := newFunctionRuntimeProxy(reader, reader, local, controller, run.Namespace, "bash", "pod-a", "9093")
	response, err := proxy.InvokeFunction(t.Context(), &pb.InvokeFunctionRequest{Registration: &pb.FunctionRegistration{RunUid: string(run.UID)}, InvocationId: "invoke-1", Input: []byte(`{"ok":true}`), ContentType: "application/json"})
	if err != nil {
		t.Fatalf("InvokeFunction: %v", err)
	}
	if response.GetInvocationId() != "invoke-1" || string(response.GetOutput()) != `{"ok":true}` {
		t.Fatalf("response = %#v", response)
	}
	if got := response.GetOutputs(); len(got) != 2 || got["from-file"] != "value" || got["from-adapter"] != "value" {
		t.Fatalf("outputs = %#v, want merged adapter and file values", got)
	}
	lines := decodeSessionLogLines(t, logs.String())
	if len(lines) != 1 || lines[0].InvocationID != "invoke-1" || lines[0].Operation != "function_invoke" || lines[0].Outcome != "succeeded" || lines[0].Stream != "audit" {
		t.Fatalf("function invocation audit logs = %#v", lines)
	}
}

func TestFunctionRuntimeProxyForwardsToOwner(t *testing.T) {
	run := proxyFunctionRun("function-run", "bash", "pod-b", "pod-b-uid")
	owner := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-b", Namespace: run.Namespace, UID: types.UID("pod-b-uid"), Labels: map[string]string{"runtime": "bash"}}, Status: corev1.PodStatus{PodIP: "10.0.0.2"}}
	reader := newSessionProxyReader(t, run, owner)
	proxy := newFunctionRuntimeProxy(reader, reader, &functionRuntimeClient{}, &Controller{}, run.Namespace, "bash", "pod-a", "9093")
	proxy.dialPeer = func(_ context.Context, address string) (pb.FunctionRuntimeClient, io.Closer, error) {
		if address != net.JoinHostPort(owner.Status.PodIP, "9093") {
			t.Fatalf("peer address = %q", address)
		}
		return &functionRuntimeClient{invoke: func(ctx context.Context, request *pb.InvokeFunctionRequest) (*pb.InvokeFunctionResponse, error) {
			values, _ := metadata.FromOutgoingContext(ctx)
			if len(values.Get(sessionForwardedMetadataKey)) == 0 {
				t.Fatal("missing forwarding marker")
			}
			return &pb.InvokeFunctionResponse{}, nil
		}}, nopCloser{}, nil
	}
	if _, err := proxy.InvokeFunction(t.Context(), &pb.InvokeFunctionRequest{Registration: &pb.FunctionRegistration{RunUid: string(run.UID)}}); err != nil {
		t.Fatalf("InvokeFunction: %v", err)
	}
}

func proxyFunctionRun(name, runtimeName, podName, podUID string) *v1alpha1.Run {
	return &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name + "-uid")}, Spec: v1alpha1.RunSpec{Runtime: runtimeName, Mode: v1alpha1.RunMode{Function: &v1alpha1.RunFunctionMode{Handler: "handler.invoke"}}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunReady, AssignedPod: podName, AssignedPodUID: podUID}}
}

type functionRuntimeClient struct {
	invoke func(context.Context, *pb.InvokeFunctionRequest) (*pb.InvokeFunctionResponse, error)
}

func (c *functionRuntimeClient) RegisterFunction(context.Context, *pb.RegisterFunctionRequest, ...grpc.CallOption) (*pb.RegisterFunctionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "RegisterFunction")
}
func (c *functionRuntimeClient) FunctionStatus(context.Context, *pb.FunctionStatusRequest, ...grpc.CallOption) (*pb.FunctionStatusResponse, error) {
	return nil, status.Error(codes.Unimplemented, "FunctionStatus")
}
func (c *functionRuntimeClient) InvokeFunction(ctx context.Context, request *pb.InvokeFunctionRequest, _ ...grpc.CallOption) (*pb.InvokeFunctionResponse, error) {
	if c.invoke == nil {
		return nil, status.Error(codes.Unimplemented, "InvokeFunction")
	}
	return c.invoke(ctx, request)
}
func (c *functionRuntimeClient) UnregisterFunction(context.Context, *pb.UnregisterFunctionRequest, ...grpc.CallOption) (*pb.UnregisterFunctionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "UnregisterFunction")
}
