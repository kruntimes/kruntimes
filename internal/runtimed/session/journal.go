package session

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

const (
	journalDataKey        = "journal.json"
	journalLabel          = "kruntimes.io/session-operation"
	runUIDLabel           = "kruntimes.io/run-uid"
	terminalLabel         = "kruntimes.io/terminal"
	terminalAtAnnotation  = "kruntimes.io/terminal-at"
	operationIDAnnotation = "kruntimes.io/operation-id"

	maxJournalBytes         = 768 << 10
	maxJournalUpdateRetries = 5
)

// ErrJournalNotFound reports an absent journal to a backend caller. The
// store maps it to a gRPC NotFound status.
var ErrJournalNotFound = errors.New("session journal not found")

// JournalRef identifies one operation journal without exposing the
// backing store kind.
type JournalRef struct {
	Namespace   string
	RunUID      string
	RunName     string
	OperationID string
}

type JournalSummary struct {
	Ref        JournalRef
	TerminalAt time.Time
}

// JournalBackend persists one operation journal per Ref. Implementations
// own their storage-specific read-modify-write, conflict retry, and deletion
// semantics; the store keeps digest, sequence, active, and subscriber logic.
type JournalBackend interface {
	// Create stores a new journal. created=false means the journal already
	// exists and the store must validate its digest.
	Create(ctx context.Context, ref JournalRef, record *StoredOperation) (created bool, err error)

	// Read returns ErrJournalNotFound when the journal does not exist.
	Read(ctx context.Context, ref JournalRef) (*StoredOperation, error)

	// Update applies mutate to the current journal and persists the result.
	// Implementations retry resourceVersion conflicts and pass the latest
	// record to mutate each time.
	Update(ctx context.Context, ref JournalRef, mutate func(*StoredOperation) error) (*StoredOperation, error)

	// Delete removes a journal. It is idempotent; a missing journal succeeds.
	Delete(ctx context.Context, ref JournalRef) error

	// ListTerminal returns summaries for terminal journals only.
	ListTerminal(ctx context.Context) ([]JournalSummary, error)
}

func journalRefForRun(run *v1alpha1.Run, operationID string) JournalRef {
	if run == nil {
		return JournalRef{OperationID: operationID}
	}
	return JournalRef{
		Namespace:   run.Namespace,
		RunUID:      string(run.UID),
		RunName:     run.Name,
		OperationID: operationID,
	}
}

func journalName(ref JournalRef) string {
	sum := sha256.Sum256([]byte(ref.RunUID + "/" + ref.OperationID))
	return "kruntimes-session-operation-" + hex.EncodeToString(sum[:])[:24]
}

func journalKey(ref JournalRef) string {
	return ref.Namespace + "/" + ref.RunUID + "/" + ref.OperationID
}

// markJournalMetadata adds the labels and annotations needed by
// ListTerminal. The terminal-at annotation is only set for terminal journals.
func markJournalMetadata(journal *corev1.ConfigMap, ref JournalRef, record *StoredOperation) {
	if journal.Labels == nil {
		journal.Labels = make(map[string]string)
	}
	journal.Labels[journalLabel] = "true"
	journal.Labels[runUIDLabel] = ref.RunUID
	if journal.Annotations == nil {
		journal.Annotations = make(map[string]string)
	}
	journal.Annotations[operationIDAnnotation] = ref.OperationID
	if record == nil || !record.Terminal {
		return
	}
	terminalAt := record.UpdatedAt.Time
	if terminalAt.IsZero() {
		terminalAt = time.Now()
	}
	journal.Labels[terminalLabel] = "true"
	journal.Annotations[terminalAtAnnotation] = terminalAt.UTC().Format(time.RFC3339Nano)
}

// configMapJournalBackend stores each journal as one ConfigMap owned by
// the Run. This is the default production backend.
type configMapJournalBackend struct {
	writer    client.Client
	reader    client.Reader
	namespace string
}

func NewConfigMapJournalBackend(writer client.Client, reader client.Reader, namespace string) *configMapJournalBackend {
	if reader == nil {
		reader = writer
	}
	return &configMapJournalBackend{writer: writer, reader: reader, namespace: namespace}
}

func (b *configMapJournalBackend) Create(ctx context.Context, ref JournalRef, record *StoredOperation) (bool, error) {
	if b == nil || b.writer == nil || b.reader == nil {
		return false, status.Error(codes.FailedPrecondition, "Session operation journal backend is not configured")
	}
	encoded, err := encodeJournal(record)
	if err != nil {
		return false, err
	}
	journal := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      journalName(ref),
			Namespace: ref.Namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1alpha1.GroupVersion.String(),
				Kind:       "Run",
				Name:       ref.RunName,
				UID:        types.UID(ref.RunUID),
			}},
		},
		Data: map[string]string{journalDataKey: encoded},
	}
	markJournalMetadata(journal, ref, record)
	if err := b.writer.Create(ctx, journal); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return false, nil
		}
		return false, status.Errorf(codes.Unavailable, "create session operation journal: %v", err)
	}
	return true, nil
}

func (b *configMapJournalBackend) Read(ctx context.Context, ref JournalRef) (*StoredOperation, error) {
	if b == nil || b.reader == nil {
		return nil, status.Error(codes.FailedPrecondition, "Session operation journal backend is not configured")
	}
	journal := &corev1.ConfigMap{}
	if err := b.reader.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: journalName(ref)}, journal); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, ErrJournalNotFound
		}
		return nil, status.Errorf(codes.Unavailable, "read session operation journal: %v", err)
	}
	return decodeJournal(journal)
}

func (b *configMapJournalBackend) Update(ctx context.Context, ref JournalRef, mutate func(*StoredOperation) error) (*StoredOperation, error) {
	if b == nil || b.writer == nil || b.reader == nil {
		return nil, status.Error(codes.FailedPrecondition, "Session operation journal backend is not configured")
	}
	key := client.ObjectKey{Namespace: ref.Namespace, Name: journalName(ref)}
	var conflict error
	for attempt := 0; attempt < maxJournalUpdateRetries; attempt++ {
		journal := &corev1.ConfigMap{}
		if err := b.reader.Get(ctx, key, journal); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, ErrJournalNotFound
			}
			return nil, status.Errorf(codes.Unavailable, "read session operation journal: %v", err)
		}
		record, err := decodeJournal(journal)
		if err != nil {
			return nil, err
		}
		if err := mutate(record); err != nil {
			return nil, err
		}
		encoded, err := encodeJournal(record)
		if err != nil {
			return nil, err
		}
		journal.Data[journalDataKey] = encoded
		markJournalMetadata(journal, ref, record)
		if err := b.writer.Update(ctx, journal); err != nil {
			if apierrors.IsConflict(err) {
				conflict = err
				continue
			}
			return nil, status.Errorf(codes.Unavailable, "persist session operation journal: %v", err)
		}
		return record, nil
	}
	return nil, status.Errorf(codes.Unavailable, "persist session operation journal: %v", conflict)
}

func (b *configMapJournalBackend) Delete(ctx context.Context, ref JournalRef) error {
	if b == nil || b.writer == nil {
		return status.Error(codes.FailedPrecondition, "Session operation journal backend is not configured")
	}
	err := b.writer.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: ref.Namespace,
		Name:      journalName(ref),
	}})
	if err != nil && !apierrors.IsNotFound(err) {
		return status.Errorf(codes.Unavailable, "delete session operation journal: %v", err)
	}
	return nil
}

func (b *configMapJournalBackend) ListTerminal(ctx context.Context) ([]JournalSummary, error) {
	if b == nil || b.reader == nil {
		return nil, status.Error(codes.FailedPrecondition, "Session operation journal backend is not configured")
	}
	var journals corev1.ConfigMapList
	if err := b.reader.List(ctx, &journals,
		client.InNamespace(b.namespace),
		client.MatchingLabels{
			journalLabel:  "true",
			terminalLabel: "true",
		},
	); err != nil {
		return nil, status.Errorf(codes.Unavailable, "list terminal session operation journals: %v", err)
	}
	summaries := make([]JournalSummary, 0, len(journals.Items))
	for i := range journals.Items {
		journal := &journals.Items[i]
		runUID := journal.Labels[runUIDLabel]
		operationID := journal.Annotations[operationIDAnnotation]
		if runUID == "" || operationID == "" {
			// Legacy journals are not backfilled; only new journals carry the
			// metadata needed for pruning.
			continue
		}
		terminalAt, err := time.Parse(time.RFC3339Nano, journal.Annotations[terminalAtAnnotation])
		if err != nil {
			continue
		}
		runName := ""
		for _, owner := range journal.OwnerReferences {
			if owner.Kind == "Run" {
				runName = owner.Name
				break
			}
		}
		summaries = append(summaries, JournalSummary{
			Ref: JournalRef{
				Namespace:   journal.Namespace,
				RunUID:      runUID,
				RunName:     runName,
				OperationID: operationID,
			},
			TerminalAt: terminalAt,
		})
	}
	return summaries, nil
}

// memoryJournalBackend is the test backend. It implements the same
// interface without an API server.
type memoryJournalBackend struct {
	mu       sync.Mutex
	journals map[string]*memorySessionJournal
}

type memorySessionJournal struct {
	ref    JournalRef
	record *StoredOperation
}

func NewMemoryJournalBackend() *memoryJournalBackend {
	return &memoryJournalBackend{journals: make(map[string]*memorySessionJournal)}
}

func (b *memoryJournalBackend) Create(_ context.Context, ref JournalRef, record *StoredOperation) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := journalKey(ref)
	if b.journals[key] != nil {
		return false, nil
	}
	b.journals[key] = &memorySessionJournal{ref: ref, record: cloneStoredOperation(record)}
	return true, nil
}

func (b *memoryJournalBackend) Read(_ context.Context, ref JournalRef) (*StoredOperation, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	journal := b.journals[journalKey(ref)]
	if journal == nil {
		return nil, ErrJournalNotFound
	}
	return cloneStoredOperation(journal.record), nil
}

func (b *memoryJournalBackend) Update(_ context.Context, ref JournalRef, mutate func(*StoredOperation) error) (*StoredOperation, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	journal := b.journals[journalKey(ref)]
	if journal == nil {
		return nil, ErrJournalNotFound
	}
	record := cloneStoredOperation(journal.record)
	if err := mutate(record); err != nil {
		return nil, err
	}
	journal.record = record
	return cloneStoredOperation(record), nil
}

func (b *memoryJournalBackend) Delete(_ context.Context, ref JournalRef) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.journals, journalKey(ref))
	return nil
}

func (b *memoryJournalBackend) ListTerminal(_ context.Context) ([]JournalSummary, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	summaries := make([]JournalSummary, 0)
	for _, journal := range b.journals {
		if journal.record == nil || !journal.record.Terminal {
			continue
		}
		summaries = append(summaries, JournalSummary{
			Ref:        journal.ref,
			TerminalAt: journal.record.UpdatedAt.Time,
		})
	}
	return summaries, nil
}

func encodeJournal(record *StoredOperation) (string, error) {
	encoded, err := json.Marshal(record)
	if err != nil {
		return "", status.Errorf(codes.Internal, "encode session operation journal: %v", err)
	}
	if len(encoded) > maxJournalBytes {
		return "", status.Error(codes.ResourceExhausted, "session operation retained journal limit reached")
	}
	return string(encoded), nil
}

func decodeJournal(journal *corev1.ConfigMap) (*StoredOperation, error) {
	if journal == nil || journal.Data == nil || journal.Data[journalDataKey] == "" {
		return nil, status.Error(codes.Internal, "session operation journal is invalid")
	}
	record := &StoredOperation{}
	if err := json.Unmarshal([]byte(journal.Data[journalDataKey]), record); err != nil {
		return nil, status.Errorf(codes.Internal, "decode session operation journal: %v", err)
	}
	if record.OperationID == "" || record.Digest == "" || len(record.Events) > maxStoredEvents {
		return nil, status.Error(codes.Internal, "session operation journal is invalid")
	}
	return record, nil
}

func cloneStoredOperation(record *StoredOperation) *StoredOperation {
	if record == nil {
		return nil
	}
	clone := *record
	clone.Events = make([]storedOperationEvent, len(record.Events))
	for index, event := range record.Events {
		clone.Events[index] = storedOperationEvent{Sequence: event.Sequence, Value: append([]byte(nil), event.Value...)}
	}
	return &clone
}
