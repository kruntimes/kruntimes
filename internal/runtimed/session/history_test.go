package session

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
)

func TestJournalHistoryReturnsSnapshotPagesWithoutChangingActiveOperation(t *testing.T) {
	apiClient := fake.NewClientBuilder().Build()
	backend := NewConfigMapJournalBackend(apiClient, apiClient, "default")
	store := NewOperationStore(backend, JournalRetention{})
	history := JournalHistory{Reader: apiClient}
	run := journalTestRun("session")
	otherRun := journalTestRun("other-session")
	createdAt := time.Date(2026, 12, 1, 12, 0, 0, 234567890, time.UTC)
	appendNonTerminalOperation(t, store, run, ".", createdAt)
	appendTerminalOperation(t, store, otherRun, ".", createdAt)
	appendTerminalOperation(t, store, run, "done", createdAt.Add(time.Nanosecond))
	for sequence := int64(2); sequence <= 3; sequence++ {
		if err := store.Append(t.Context(), run, ".", testHistoryOutput(sequence)); err != nil {
			t.Fatal(err)
		}
	}
	items, next, err := history.List(t.Context(), run, 8, "")
	if err != nil || next != "" || len(items) != 2 {
		t.Fatalf("List() = %#v, %q, %v", items, next, err)
	}
	for _, item := range items {
		if item.OperationID == "." && (item.Terminal || item.LastSequence != 3 || !item.CreatedAt.Equal(createdAt)) {
			t.Fatalf("active operation summary = %#v", item)
		}
		if item.OperationID == "done" && (!item.Terminal || item.LastSequence != 2) {
			t.Fatalf("terminal operation summary = %#v", item)
		}
	}
	if _, _, err := history.List(t.Context(), run, 8, string(otherRun.UID)+":token"); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("List() with a token for a different Run = %v, want InvalidArgument", err)
	}
	if err := store.Append(t.Context(), run, ".", testHistoryOutput(4)); err != nil {
		t.Fatal(err)
	}
	events, nextSequence, err := history.ReadEvents(t.Context(), run, ".", "", 0, 3, 2)
	if err != nil || len(events) != 2 || events[0].GetSequence() != 1 || events[1].GetSequence() != 2 || nextSequence != 2 {
		t.Fatalf("ReadEvents() first page = %v, %d, %v", events, nextSequence, err)
	}
	events, nextSequence, err = history.ReadEvents(t.Context(), run, ".", "", nextSequence, 3, 2)
	if err != nil || len(events) != 1 || events[0].GetSequence() != 3 || nextSequence != 0 || !store.Active(run, ".") {
		t.Fatalf("ReadEvents() final page = %v, %d, %v", events, nextSequence, err)
	}
	if _, _, err := history.ReadEvents(t.Context(), run, ".", "replaced-journal-uid", 0, 3, 2); status.Code(err) != codes.NotFound {
		t.Fatalf("ReadEvents() with another journal UID = %v, want NotFound", err)
	}
	journal := &corev1.ConfigMap{}
	if err := apiClient.Get(t.Context(), client.ObjectKey{Namespace: run.Namespace, Name: journalName(journalRefForRun(run, "."))}, journal); err != nil {
		t.Fatal(err)
	}
	journal.OwnerReferences[0].UID = otherRun.UID
	if err := apiClient.Update(t.Context(), journal); err != nil {
		t.Fatal(err)
	}
	if _, _, err := history.ReadEvents(t.Context(), run, ".", "", 0, 3, 2); status.Code(err) != codes.NotFound {
		t.Fatalf("ReadEvents() with a mismatched owner = %v, want NotFound", err)
	}
}

func testHistoryOutput(sequence int64) *pb.SessionOperationEvent {
	return &pb.SessionOperationEvent{
		Sequence: sequence,
		Event: &pb.SessionOperationEvent_Output{Output: &pb.SessionOperationOutput{
			Stream: pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDOUT,
			Data:   []byte("output"),
		}},
	}
}
