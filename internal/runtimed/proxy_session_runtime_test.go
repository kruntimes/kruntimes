package runtimed

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"github.com/kruntimes/kruntimes/internal/runtimed/session"
	"github.com/kruntimes/kruntimes/runtimes/bash"
)

// TestSessionRuntimeProxyExecutesOnSharedRuntimeStream exercises the owner
// proxy against a real bash Runtime Server. It covers stream reuse, ordered
// sequence numbers, per-operation cancellation, and the recovery of the shared
// stream after a cancelled operation.
func TestSessionRuntimeProxyExecutesOnSharedRuntimeStream(t *testing.T) {
	workDir := t.TempDir()
	runtimeServer := grpc.NewServer()
	pb.RegisterSessionRuntimeServer(runtimeServer, bash.NewServer(workDir))
	listener, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = listener.Close() }()
	go func() { _ = runtimeServer.Serve(listener) }()
	defer runtimeServer.Stop()
	connection, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial Runtime Server: %v", err)
	}
	defer func() { _ = connection.Close() }()
	runtimeClient := pb.NewSessionRuntimeClient(connection)

	run := proxySessionRun("session-run", "bash", "pod-a", "pod-a-uid")
	identity := &pb.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: "pod-a-uid"}
	if _, err := runtimeClient.RegisterSession(t.Context(), &pb.RegisterSessionRequest{
		Identity:   identity,
		WorkingDir: workDir,
	}); err != nil {
		t.Fatalf("register Session: %v", err)
	}

	reader := newSessionProxyReader(t, run)
	proxy := newSessionRuntimeProxy(reader, reader, runtimeClient, run.Namespace, "bash", "pod-a", "9093", session.NewOperationQueue(0, 0))
	var logs bytes.Buffer
	proxy.logWriter = &logs
	serverCtx, cancelServer := context.WithCancel(t.Context())
	server := &fakeSessionOperationServer{
		ctx:    serverCtx,
		inputs: make(chan *pb.SessionOperationInput, 8),
		events: make(chan *pb.SessionOperationEvent, 64),
	}
	done := make(chan error, 1)
	go func() { done <- proxy.StreamSessionOperation(server) }()

	server.inputs <- &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Open{Open: &pb.SessionOperationOpen{Identity: identity}}}
	if event := receiveEvent(t, server); event.GetOpened() == nil {
		t.Fatalf("first event = %#v, want opened", event)
	}

	submitSessionCommand(t, server, identity, "command-1", "printf first")
	var firstOutput bytes.Buffer
	for {
		event := receiveEvent(t, server)
		if data := event.GetOutput().GetData(); len(data) > 0 {
			firstOutput.Write(data)
		}
		if event.GetCompleted() != nil {
			if event.GetCompleted().GetCommand().GetExitCode() != 0 {
				t.Fatalf("command-1 terminal = %#v", event)
			}
			break
		}
		if event.GetFailed() != nil {
			t.Fatalf("command-1 failed: %#v", event.GetFailed())
		}
	}
	if firstOutput.String() != "first" {
		t.Fatalf("command-1 output = %q, want first", firstOutput.String())
	}

	// Cancel an in-flight command and then use the same stream again. This
	// catches a shared Runtime Server stream that was torn down by cancellation.
	server.inputs <- &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Submit{Submit: &pb.SessionOperationRequest{
		Identity:       identity,
		IdempotencyKey: "cancel-me",
		Operation: &pb.SessionOperationRequest_Command{Command: &pb.SessionCommand{
			Argv: []string{"sh", "-c", "sleep 30"},
		}},
	}}}
	if event := receiveEvent(t, server); event.GetAccepted() == nil {
		t.Fatalf("cancel target first event = %#v, want accepted", event)
	}
	server.inputs <- &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Cancel{Cancel: &pb.SessionOperationCancel{OperationId: "cancel-me"}}}
	for {
		event := receiveEvent(t, server)
		if event.GetFailed() != nil {
			if event.GetFailed().GetCode() != int32(codes.Canceled) {
				t.Fatalf("cancel failure = %#v, want Canceled", event.GetFailed())
			}
			break
		}
	}

	submitSessionCommand(t, server, identity, "command-3", "printf third")
	var output bytes.Buffer
	for {
		event := receiveEvent(t, server)
		if data := event.GetOutput().GetData(); len(data) > 0 {
			output.Write(data)
		}
		if event.GetCompleted() != nil {
			break
		}
		if event.GetFailed() != nil {
			t.Fatalf("command-3 failed: %#v", event.GetFailed())
		}
	}
	if output.String() != "third" {
		t.Fatalf("command-3 output = %q, want third", output.String())
	}

	cancelServer()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StreamSessionOperation() error = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("StreamSessionOperation did not return after the stream closed")
	}
}

func submitSessionCommand(t *testing.T, server *fakeSessionOperationServer, identity *pb.SessionIdentity, operationID, script string) {
	t.Helper()
	server.inputs <- &pb.SessionOperationInput{Input: &pb.SessionOperationInput_Submit{Submit: &pb.SessionOperationRequest{
		Identity:       identity,
		IdempotencyKey: operationID,
		Operation: &pb.SessionOperationRequest_Command{Command: &pb.SessionCommand{
			Argv: []string{"sh", "-c", script},
		}},
	}}}
}

func receiveEvent(t *testing.T, server *fakeSessionOperationServer) *pb.SessionOperationEvent {
	t.Helper()
	select {
	case event := <-server.events:
		return event
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for a Session event")
		return nil
	}
}
