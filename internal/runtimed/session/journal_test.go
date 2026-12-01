package session

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

func journalTestRun(name string) *v1alpha1.Run {
	return &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name + "-uid")}}
}

func TestConfigMapSessionJournalBackendLifecycle(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	apiClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	backend := NewConfigMapJournalBackend(apiClient, apiClient, "default")
	run := journalTestRun("session")
	ref := journalRefForRun(run, "turn-1")
	createdAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	record := &StoredOperation{
		OperationID: "turn-1",
		Digest:      "digest",
		CreatedAt:   metav1.NewTime(createdAt),
		UpdatedAt:   metav1.NewTime(createdAt),
	}
	if created, err := backend.Create(t.Context(), ref, record); err != nil || !created {
		t.Fatalf("Create() = created %t, err %v", created, err)
	}
	if got, err := backend.Read(t.Context(), ref); err != nil || got.Digest != "digest" {
		t.Fatalf("Read() = %#v, err %v", got, err)
	}

	journal := &corev1.ConfigMap{}
	if err := apiClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: journalName(ref)}, journal); err != nil {
		t.Fatalf("get journal: %v", err)
	}
	if journal.Labels[journalLabel] != "true" || journal.Labels[runUIDLabel] != "session-uid" {
		t.Fatalf("journal labels = %#v", journal.Labels)
	}
	if journal.Annotations[operationIDAnnotation] != "turn-1" {
		t.Fatalf("journal annotations = %#v", journal.Annotations)
	}
	if len(journal.OwnerReferences) != 1 || journal.OwnerReferences[0].Kind != "Run" || journal.OwnerReferences[0].Name != "session" {
		t.Fatalf("journal owner references = %#v", journal.OwnerReferences)
	}

	terminalAt := time.Date(2026, 12, 1, 12, 0, 0, 123, time.UTC)
	event := &pb.SessionOperationEvent{
		Sequence: 1,
		Event:    &pb.SessionOperationEvent_Completed{Completed: &pb.SessionOperationResult{}},
	}
	encoded, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := backend.Update(t.Context(), ref, func(record *StoredOperation) error {
		record.Events = append(record.Events, storedOperationEvent{Sequence: 1, Value: encoded})
		record.Terminal = true
		record.UpdatedAt = metav1.NewTime(terminalAt)
		return nil
	})
	if err != nil || !updated.Terminal {
		t.Fatalf("Update() = %#v, err %v", updated, err)
	}
	if err := apiClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: journalName(ref)}, journal); err != nil {
		t.Fatalf("get terminal journal: %v", err)
	}
	if journal.Labels[terminalLabel] != "true" {
		t.Fatalf("terminal labels = %#v", journal.Labels)
	}
	if got, want := journal.Annotations[terminalAtAnnotation], terminalAt.Format(time.RFC3339Nano); got != want {
		t.Fatalf("terminal-at = %q, want %q", got, want)
	}

	summaries, err := backend.ListTerminal(t.Context())
	if err != nil {
		t.Fatalf("ListTerminal() error = %v", err)
	}
	if len(summaries) != 1 || summaries[0].Ref.OperationID != "turn-1" || summaries[0].Ref.RunUID != "session-uid" || !summaries[0].TerminalAt.Equal(terminalAt) {
		t.Fatalf("ListTerminal() = %#v", summaries)
	}

	if err := backend.Delete(t.Context(), ref); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if err := backend.Delete(t.Context(), ref); err != nil {
		t.Fatalf("second Delete() error = %v", err)
	}
	if _, err := backend.Read(t.Context(), ref); !errors.Is(err, ErrJournalNotFound) {
		t.Fatalf("Read() after delete = %v, want ErrJournalNotFound", err)
	}
}

type conflictOnceUpdateClient struct {
	client.Client
	remaining int
}

func (c *conflictOnceUpdateClient) Update(ctx context.Context, object client.Object, options ...client.UpdateOption) error {
	if c.remaining > 0 {
		c.remaining--
		return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, object.GetName(), errors.New("conflict"))
	}
	return c.Client.Update(ctx, object, options...)
}

func TestConfigMapSessionJournalBackendRetriesConflict(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	base := fake.NewClientBuilder().WithScheme(scheme).Build()
	apiClient := &conflictOnceUpdateClient{Client: base, remaining: 1}
	backend := NewConfigMapJournalBackend(apiClient, apiClient, "default")
	run := journalTestRun("conflict")
	ref := journalRefForRun(run, "turn-1")
	record := &StoredOperation{OperationID: "turn-1", Digest: "digest", CreatedAt: metav1.Now(), UpdatedAt: metav1.Now()}
	if created, err := backend.Create(t.Context(), ref, record); err != nil || !created {
		t.Fatalf("Create() = created %t, err %v", created, err)
	}
	event := &pb.SessionOperationEvent{Sequence: 1, Event: &pb.SessionOperationEvent_Completed{Completed: &pb.SessionOperationResult{}}}
	encoded, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := backend.Update(t.Context(), ref, func(record *StoredOperation) error {
		record.Events = append(record.Events, storedOperationEvent{Sequence: 1, Value: encoded})
		record.Terminal = true
		return nil
	})
	if err != nil || len(updated.Events) != 1 {
		t.Fatalf("Update() = %#v, err %v", updated, err)
	}
}

func TestMemorySessionJournalBackendLifecycle(t *testing.T) {
	backend := NewMemoryJournalBackend()
	run := journalTestRun("memory")
	ref := journalRefForRun(run, "turn-1")
	record := &StoredOperation{OperationID: "turn-1", Digest: "digest", CreatedAt: metav1.Now(), UpdatedAt: metav1.Now()}
	if created, err := backend.Create(t.Context(), ref, record); err != nil || !created {
		t.Fatalf("Create() = created %t, err %v", created, err)
	}
	if created, err := backend.Create(t.Context(), ref, record); err != nil || created {
		t.Fatalf("second Create() = created %t, err %v", created, err)
	}
	updated, err := backend.Update(t.Context(), ref, func(record *StoredOperation) error {
		record.Terminal = true
		record.UpdatedAt = metav1.NewTime(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
		return nil
	})
	if err != nil || !updated.Terminal {
		t.Fatalf("Update() = %#v, err %v", updated, err)
	}
	summaries, err := backend.ListTerminal(t.Context())
	if err != nil || len(summaries) != 1 || summaries[0].Ref.OperationID != "turn-1" {
		t.Fatalf("ListTerminal() = %#v, err %v", summaries, err)
	}
	if err := backend.Delete(t.Context(), ref); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if _, err := backend.Read(t.Context(), ref); !errors.Is(err, ErrJournalNotFound) {
		t.Fatalf("Read() after delete = %v, want ErrJournalNotFound", err)
	}
}

func retentionTestStore() *OperationStore {
	return NewOperationStore(NewMemoryJournalBackend(), JournalRetention{})
}

func appendTerminalOperation(t *testing.T, store *OperationStore, run *v1alpha1.Run, operationID string, terminalAt time.Time) {
	t.Helper()
	store.now = func() time.Time { return terminalAt }
	if _, created, err := store.Begin(t.Context(), run, operationID, "digest-"+operationID); err != nil || !created {
		t.Fatalf("Begin(%s) = created %t, err %v", operationID, created, err)
	}
	if err := store.Append(t.Context(), run, operationID, testAcceptedEvent(1, operationID)); err != nil {
		t.Fatalf("append accepted %s: %v", operationID, err)
	}
	completed := &pb.SessionOperationEvent{Sequence: 2, Event: &pb.SessionOperationEvent_Completed{Completed: &pb.SessionOperationResult{}}}
	if err := store.Append(t.Context(), run, operationID, completed); err != nil {
		t.Fatalf("append completed %s: %v", operationID, err)
	}
}

func appendNonTerminalOperation(t *testing.T, store *OperationStore, run *v1alpha1.Run, operationID string, at time.Time) {
	t.Helper()
	store.now = func() time.Time { return at }
	if _, created, err := store.Begin(t.Context(), run, operationID, "digest-"+operationID); err != nil || !created {
		t.Fatalf("Begin(%s) = created %t, err %v", operationID, created, err)
	}
	if err := store.Append(t.Context(), run, operationID, testAcceptedEvent(1, operationID)); err != nil {
		t.Fatalf("append accepted %s: %v", operationID, err)
	}
}

func assertJournalDeleted(t *testing.T, store *OperationStore, run *v1alpha1.Run, operationID string) {
	t.Helper()
	_, err := store.Record(t.Context(), run, operationID)
	if status.Code(err) != codes.NotFound {
		t.Fatalf("Record(%s) code = %s, want NotFound (err %v)", operationID, status.Code(err), err)
	}
}

func assertJournalKept(t *testing.T, store *OperationStore, run *v1alpha1.Run, operationID string, terminal bool) {
	t.Helper()
	record, err := store.Record(t.Context(), run, operationID)
	if err != nil {
		t.Fatalf("Record(%s) error = %v", operationID, err)
	}
	if record.Terminal != terminal {
		t.Fatalf("Record(%s).Terminal = %t, want %t", operationID, record.Terminal, terminal)
	}
}

func TestSessionOperationStorePrunesTerminalJournalsByTTL(t *testing.T) {
	store := retentionTestStore()
	store.retention = JournalRetention{TerminalTTL: 90 * time.Minute}
	run := journalTestRun("ttl-run")
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	appendTerminalOperation(t, store, run, "old", base)
	appendTerminalOperation(t, store, run, "new", base.Add(2*time.Hour))

	store.PruneTerminalJournals(t.Context(), base.Add(2*time.Hour+30*time.Minute))
	assertJournalDeleted(t, store, run, "old")
	assertJournalKept(t, store, run, "new", true)
}

func TestSessionOperationStorePrunesTerminalJournalsByCount(t *testing.T) {
	store := retentionTestStore()
	store.retention = JournalRetention{MaxTerminalPerRun: 2}
	run := journalTestRun("count-run")
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	appendTerminalOperation(t, store, run, "oldest", base)
	appendTerminalOperation(t, store, run, "middle", base.Add(time.Minute))
	appendTerminalOperation(t, store, run, "newest", base.Add(2*time.Minute))

	store.PruneTerminalJournals(t.Context(), base.Add(24*time.Hour))
	assertJournalDeleted(t, store, run, "oldest")
	assertJournalKept(t, store, run, "middle", true)
	assertJournalKept(t, store, run, "newest", true)
}

func TestSessionOperationStorePrunesTerminalJournalsInTerminalOrder(t *testing.T) {
	store := retentionTestStore()
	store.retention = JournalRetention{MaxTerminalPerRun: 1}
	run := journalTestRun("order-run")
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	appendTerminalOperation(t, store, run, "newest", base.Add(2*time.Minute))
	appendTerminalOperation(t, store, run, "oldest", base)
	appendTerminalOperation(t, store, run, "middle", base.Add(time.Minute))

	store.PruneTerminalJournals(t.Context(), base.Add(24*time.Hour))
	assertJournalDeleted(t, store, run, "oldest")
	assertJournalDeleted(t, store, run, "middle")
	assertJournalKept(t, store, run, "newest", true)
}

func TestSessionOperationStoreRetentionZeroLimitsKeepJournals(t *testing.T) {
	store := retentionTestStore()
	store.retention = JournalRetention{}
	run := journalTestRun("unlimited-run")
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	appendTerminalOperation(t, store, run, "old", base)
	appendTerminalOperation(t, store, run, "new", base.Add(time.Hour))

	store.PruneTerminalJournals(t.Context(), base.Add(24*time.Hour))
	assertJournalKept(t, store, run, "old", true)
	assertJournalKept(t, store, run, "new", true)
}

func TestSessionOperationStoreNeverPrunesNonTerminalJournals(t *testing.T) {
	store := retentionTestStore()
	store.retention = JournalRetention{TerminalTTL: time.Nanosecond, MaxTerminalPerRun: 1}
	run := journalTestRun("active-run")
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	appendNonTerminalOperation(t, store, run, "active", base)
	appendTerminalOperation(t, store, run, "terminal", base.Add(time.Hour))

	store.PruneTerminalJournals(t.Context(), base.Add(24*time.Hour))
	assertJournalKept(t, store, run, "active", false)
	assertJournalDeleted(t, store, run, "terminal")
}

func TestSessionOperationStoreEnforcesEventAndJournalLimits(t *testing.T) {
	run := journalTestRun("limits-run")
	t.Run("event count", func(t *testing.T) {
		store := retentionTestStore()
		if _, created, err := store.Begin(t.Context(), run, "events", "digest"); err != nil || !created {
			t.Fatalf("Begin() = created %t, err %v", created, err)
		}
		for sequence := int64(1); sequence <= maxStoredEvents; sequence++ {
			event := &pb.SessionOperationEvent{Sequence: sequence, Event: &pb.SessionOperationEvent_Output{Output: &pb.SessionOperationOutput{Stream: pb.SessionOperationOutputStream_SESSION_OPERATION_OUTPUT_STREAM_STDOUT, Data: []byte("x")}}}
			if err := store.Append(t.Context(), run, "events", event); err != nil {
				t.Fatalf("append event %d: %v", sequence, err)
			}
		}
		event := &pb.SessionOperationEvent{Sequence: maxStoredEvents + 1, Event: &pb.SessionOperationEvent_Output{Output: &pb.SessionOperationOutput{Data: []byte("x")}}}
		if err := store.Append(t.Context(), run, "events", event); status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("append beyond event limit = %v, want ResourceExhausted", err)
		}
	})
	t.Run("event bytes", func(t *testing.T) {
		store := retentionTestStore()
		if _, created, err := store.Begin(t.Context(), run, "bytes", "digest"); err != nil || !created {
			t.Fatalf("Begin() = created %t, err %v", created, err)
		}
		event := &pb.SessionOperationEvent{Sequence: 1, Event: &pb.SessionOperationEvent_Output{Output: &pb.SessionOperationOutput{Data: bytes.Repeat([]byte("x"), maxStoredEventBytes)}}}
		if err := store.Append(t.Context(), run, "bytes", event); status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("append oversized event = %v, want ResourceExhausted", err)
		}
	})
	t.Run("journal bytes", func(t *testing.T) {
		store := retentionTestStore()
		if _, created, err := store.Begin(t.Context(), run, "journal", "digest"); err != nil || !created {
			t.Fatalf("Begin() = created %t, err %v", created, err)
		}
		for sequence := int64(1); sequence <= maxStoredEvents; sequence++ {
			event := &pb.SessionOperationEvent{Sequence: sequence, Event: &pb.SessionOperationEvent_Output{Output: &pb.SessionOperationOutput{Data: bytes.Repeat([]byte("x"), 6<<10)}}}
			err := store.Append(t.Context(), run, "journal", event)
			if err == nil {
				continue
			}
			if status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("append journal event %d: %v", sequence, err)
			}
			return
		}
		t.Fatal("expected the retained journal byte limit to be reached")
	})
}
