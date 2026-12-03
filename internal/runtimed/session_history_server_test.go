package runtimed

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimev1 "github.com/kruntimes/kruntimes/api/runtime/v1"
	pb "github.com/kruntimes/kruntimes/api/runtimed/v1"
	"github.com/kruntimes/kruntimes/internal/runtimed/session"
)

func TestSessionHistoryServesJournalFromNonOwner(t *testing.T) {
	run := proxySessionRun("session", "bash", "owner-pod", "owner-uid")
	reader := newSessionProxyReader(t, run)
	store := session.NewOperationStore(session.NewConfigMapJournalBackend(reader, reader, run.Namespace), session.JournalRetention{})
	if _, created, err := store.Begin(t.Context(), run, "previous", "digest"); err != nil || !created {
		t.Fatalf("Begin() created %t, error %v", created, err)
	}
	if err := store.Append(t.Context(), run, "previous", sessionOperationAccepted(1, "previous")); err != nil {
		t.Fatal(err)
	}
	// The reader has no owner Pod, so forwarding to it would fail.
	proxy := newSessionRuntimeProxy(reader, reader, &sessionRuntimeClient{}, run.Namespace, "bash", "another-pod", "9093", session.NewOperationQueue(0, 0))
	server := &sessionHistoryServer{
		sessionRun: proxy.sessionRun,
		journal:    session.JournalHistory{Reader: reader},
	}
	identity := &runtimev1.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: "owner-uid"}
	page, err := server.ListOperations(t.Context(), &pb.ListOperationsRequest{Identity: identity})
	if err != nil || len(page.GetItems()) != 1 || page.Items[0].GetOperationId() != "previous" || page.Items[0].GetLastSequence() != 1 {
		t.Fatalf("ListOperations() = %v, error %v", page, err)
	}
	request := &pb.ReadOperationEventsRequest{Identity: identity, OperationId: "previous", ThroughSequence: 1}
	events, err := server.ReadOperationEvents(t.Context(), request)
	if err != nil || len(events.GetEvents()) != 1 || events.Events[0].GetAccepted().GetOperationId() != "previous" {
		t.Fatalf("ReadOperationEvents() = %v, error %v", events, err)
	}
	request.Identity = &runtimev1.SessionIdentity{RunUid: string(run.UID), AssignedPodUid: "stale-uid"}
	if _, err := server.ReadOperationEvents(t.Context(), request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ReadOperationEvents() with a stale assignment = %v, want FailedPrecondition", err)
	}
}
