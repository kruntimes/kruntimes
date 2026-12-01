package session

import (
	"bytes"
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

func TestSessionOperationStoreRetainsMoreThanSixtyFourOutputEvents(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	apiClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "session", Namespace: "default", UID: types.UID("run-uid")}}
	store := NewOperationStore(NewConfigMapJournalBackend(apiClient, apiClient, "default"), JournalRetention{})
	if _, created, err := store.Begin(t.Context(), run, "large-output", "digest"); err != nil || !created {
		t.Fatalf("Begin() = created %t, err %v", created, err)
	}
	if err := store.Append(t.Context(), run, "large-output", testAcceptedEvent(1, "large-output")); err != nil {
		t.Fatal(err)
	}
	for sequence := int64(2); sequence <= 80; sequence++ {
		event := &pb.SessionOperationEvent{Sequence: sequence, Event: &pb.SessionOperationEvent_Output{Output: &pb.SessionOperationOutput{Stream: pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDOUT, Data: bytes.Repeat([]byte("x"), 4096)}}}
		if err := store.Append(t.Context(), run, "large-output", event); err != nil {
			t.Fatalf("append output event %d: %v", sequence, err)
		}
	}
	completed := &pb.SessionOperationEvent{Sequence: 81, Event: &pb.SessionOperationEvent_Completed{Completed: &pb.SessionOperationResult{Command: &pb.SessionCommandResult{ExitCode: 0}}}}
	if err := store.Append(t.Context(), run, "large-output", completed); err != nil {
		t.Fatalf("append completion after large output: %v", err)
	}
	if record, err := NewOperationStore(NewConfigMapJournalBackend(apiClient, apiClient, "default"), JournalRetention{}).Record(t.Context(), run, "large-output"); err != nil || !record.Terminal || len(record.Events) != 81 {
		t.Fatalf("replayed large output = %#v, err %v", record, err)
	}
}

func TestSessionOperationStorePersistsAndReplaysEvents(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	apiClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "session", Namespace: "default", UID: types.UID("run-uid")}}
	store := NewOperationStore(NewConfigMapJournalBackend(apiClient, apiClient, "default"), JournalRetention{})
	if _, created, err := store.Begin(t.Context(), run, "turn-1", "digest"); err != nil || !created {
		t.Fatalf("Begin() = created %t, err %v", created, err)
	}
	accepted := testAcceptedEvent(1, "turn-1")
	completed := &pb.SessionOperationEvent{Sequence: 2, Event: &pb.SessionOperationEvent_Completed{Completed: &pb.SessionOperationResult{Command: &pb.SessionCommandResult{ExitCode: 0}}}}
	if err := store.Append(t.Context(), run, "turn-1", accepted); err != nil {
		t.Fatalf("append accepted: %v", err)
	}
	if err := store.Append(t.Context(), run, "turn-1", completed); err != nil {
		t.Fatalf("append completed: %v", err)
	}

	// A fresh store simulates a runtimed restart. It has no in-memory state but
	// can still replay the durable journal exactly from a cursor.
	restarted := NewOperationStore(NewConfigMapJournalBackend(apiClient, apiClient, "default"), JournalRetention{})
	events, updates, cancel, err := restarted.Subscribe(context.Background(), run, "turn-1", 1)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	defer cancel()
	if len(events) != 1 || events[0].GetSequence() != 2 || events[0].GetCompleted() == nil {
		t.Fatalf("replayed events = %#v", events)
	}
	if _, ok := <-updates; ok {
		t.Fatal("terminal operation left a live subscriber channel")
	}
}

func TestSessionOperationStoreRejectsIdempotencyKeyReuse(t *testing.T) {
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "default", UID: types.UID("run-uid")}}
	store := NewOperationStore(NewMemoryJournalBackend(), JournalRetention{})
	if _, _, err := store.Begin(t.Context(), run, "turn", "first"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Begin(t.Context(), run, "turn", "second"); err == nil {
		t.Fatal("Begin accepted a different payload for the same idempotency key")
	}
}
