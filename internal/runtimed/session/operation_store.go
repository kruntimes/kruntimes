package session

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

const (
	maxStoredEvents     = 128
	maxStoredEventBytes = 8 << 10
	subscriberSize      = 16
)

// JournalRetention controls terminal operation journal pruning. A zero
// TerminalTTL disables time-based pruning and a zero MaxTerminalPerRun disables
// count-based pruning. GCInterval defaults to one minute when a limit is set.
type JournalRetention struct {
	TerminalTTL       time.Duration
	MaxTerminalPerRun int
	GCInterval        time.Duration
}

// OperationStore keeps the digest, event sequence, active-operation, and
// subscriber state for Session operation journals. Persistence is delegated to
// a JournalBackend so the default ConfigMap storage can be replaced
// without changing the operation lifecycle.
type OperationStore struct {
	backend   JournalBackend
	retention JournalRetention
	now       func() time.Time

	mu          sync.Mutex
	active      map[string]bool
	subscribers map[string]map[chan *pb.SessionOperationEvent]struct{}
}

type StoredOperation struct {
	OperationID string                 `json:"operationID"`
	Digest      string                 `json:"digest"`
	CreatedAt   time.Time              `json:"createdAt"`
	UpdatedAt   metav1.Time            `json:"updatedAt"`
	Terminal    bool                   `json:"terminal"`
	Events      []storedOperationEvent `json:"events"`
}

type storedOperationEvent struct {
	Sequence int64  `json:"sequence"`
	Value    []byte `json:"value"`
}

func NewOperationStore(backend JournalBackend, retention JournalRetention) *OperationStore {
	return &OperationStore{
		backend:     backend,
		retention:   retention,
		now:         time.Now,
		active:      make(map[string]bool),
		subscribers: make(map[string]map[chan *pb.SessionOperationEvent]struct{}),
	}
}

func (s *OperationStore) nowTime() time.Time {
	if s != nil && s.now != nil {
		return s.now()
	}
	return time.Now()
}

// Begin creates the durable journal atomically or returns its existing record.
// The caller uses created to decide whether to submit work or attach to the
// existing operation. The digest fences accidental reuse of an idempotency key.
func (s *OperationStore) Begin(ctx context.Context, run *v1alpha1.Run, operationID, digest string) (*StoredOperation, bool, error) {
	if s == nil || s.backend == nil {
		return nil, false, status.Error(codes.FailedPrecondition, "session operation store is not configured")
	}
	if run == nil || run.UID == "" || run.Namespace == "" || operationID == "" || digest == "" {
		return nil, false, status.Error(codes.InvalidArgument, "session operation journal identity is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := operationMemoryKey(run, operationID)
	ref := journalRefForRun(run, operationID)
	now := s.nowTime()
	record := &StoredOperation{
		OperationID: operationID,
		Digest:      digest,
		CreatedAt:   now.UTC(),
		UpdatedAt:   metav1.NewTime(now),
	}
	created, err := s.backend.Create(ctx, ref, record)
	if err != nil {
		return nil, false, err
	}
	if !created {
		existing, err := s.backend.Read(ctx, ref)
		if err != nil {
			return nil, false, journalError(err)
		}
		if existing.Digest != digest {
			return nil, false, status.Error(codes.AlreadyExists, "idempotency key was used for a different session operation")
		}
		return existing, false, nil
	}
	s.active[key] = true
	return cloneStoredOperation(record), true, nil
}

// Append persists one event before it is delivered to callers. This ordering is
// what makes a cursor a safe replay boundary after a disconnect.
func (s *OperationStore) Append(ctx context.Context, run *v1alpha1.Run, operationID string, event *pb.SessionOperationEvent) error {
	if s == nil || s.backend == nil {
		return status.Error(codes.FailedPrecondition, "session operation store is not configured")
	}
	if event == nil || event.GetSequence() <= 0 {
		return status.Error(codes.InvalidArgument, "session operation event sequence is required")
	}
	encodedEvent, err := proto.Marshal(event)
	if err != nil {
		return status.Errorf(codes.Internal, "marshal session operation event: %v", err)
	}
	if len(encodedEvent) > maxStoredEventBytes {
		return status.Error(codes.ResourceExhausted, "session operation event exceeds retained event limit")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := operationMemoryKey(run, operationID)
	ref := journalRefForRun(run, operationID)
	applied := false
	mutate := func(record *StoredOperation) error {
		if record == nil {
			return status.Error(codes.NotFound, "session operation journal not found")
		}
		if record.Terminal {
			return status.Error(codes.FailedPrecondition, "session operation is already terminal")
		}
		if len(record.Events) >= int(event.GetSequence()) {
			// A backend conflict retry re-applies this mutate to the latest
			// record. If the event was already persisted, leave it unchanged.
			if len(record.Events) == int(event.GetSequence()) && record.Events[event.GetSequence()-1].Sequence == event.GetSequence() {
				return nil
			}
			return status.Errorf(codes.Internal, "session operation event sequence %d is not contiguous after %d", event.GetSequence(), len(record.Events))
		}
		if err := appendStoredEvent(record, event, encodedEvent, s.nowTime()); err != nil {
			return err
		}
		// Enforce the journal size limit for every backend, not only the
		// ConfigMap encoder.
		if _, err := encodeJournal(record); err != nil {
			return err
		}
		applied = true
		return nil
	}
	record, err := s.backend.Update(ctx, ref, mutate)
	if err != nil {
		return journalError(err)
	}
	if applied {
		s.broadcastLocked(key, event, record.Terminal)
	}
	if record.Terminal {
		delete(s.active, key)
	}
	return nil
}

func (s *OperationStore) Active(run *v1alpha1.Run, operationID string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active[operationMemoryKey(run, operationID)]
}

func (s *OperationStore) Record(ctx context.Context, run *v1alpha1.Run, operationID string) (*StoredOperation, error) {
	if s == nil || s.backend == nil {
		return nil, status.Error(codes.FailedPrecondition, "session operation store is not configured")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readLocked(ctx, run, operationID)
}

func appendStoredEvent(record *StoredOperation, event *pb.SessionOperationEvent, encoded []byte, now time.Time) error {
	if record == nil {
		return status.Error(codes.NotFound, "session operation journal not found")
	}
	if record.Terminal {
		return status.Error(codes.FailedPrecondition, "session operation is already terminal")
	}
	if len(record.Events) >= maxStoredEvents {
		return status.Error(codes.ResourceExhausted, "session operation retained event limit reached")
	}
	if want := int64(len(record.Events) + 1); event.GetSequence() != want {
		return status.Errorf(codes.Internal, "session operation event sequence %d is not contiguous after %d", event.GetSequence(), want-1)
	}
	record.Events = append(record.Events, storedOperationEvent{Sequence: event.GetSequence(), Value: encoded})
	record.UpdatedAt = metav1.NewTime(now)
	record.Terminal = event.GetCompleted() != nil || event.GetFailed() != nil
	return nil
}

// Subscribe returns retained events strictly after afterSequence and a bounded
// live channel. If a slow reader fills that channel it is detached; its cursor
// remains durable and it can reattach to the retained events without
// rerunning the operation.
func (s *OperationStore) Subscribe(ctx context.Context, run *v1alpha1.Run, operationID string, afterSequence int64) ([]*pb.SessionOperationEvent, <-chan *pb.SessionOperationEvent, func(), error) {
	if afterSequence < 0 {
		return nil, nil, nil, status.Error(codes.InvalidArgument, "session operation cursor cannot be negative")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := operationMemoryKey(run, operationID)
	record, err := s.readLocked(ctx, run, operationID)
	if err != nil {
		return nil, nil, nil, err
	}
	events, err := storedOperationEventsInRange(record, afterSequence, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	updates := make(chan *pb.SessionOperationEvent, subscriberSize)
	if record.Terminal {
		close(updates)
		return events, updates, func() {}, nil
	}
	if s.subscribers[key] == nil {
		s.subscribers[key] = make(map[chan *pb.SessionOperationEvent]struct{})
	}
	s.subscribers[key][updates] = struct{}{}
	cancel := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if subscribers := s.subscribers[key]; subscribers != nil {
			if _, ok := subscribers[updates]; ok {
				delete(subscribers, updates)
				close(updates)
			}
		}
	}
	return events, updates, cancel, nil
}

func (s *OperationStore) readLocked(ctx context.Context, run *v1alpha1.Run, operationID string) (*StoredOperation, error) {
	if s == nil || s.backend == nil || run == nil || run.UID == "" {
		return nil, status.Error(codes.InvalidArgument, "session operation identity is required")
	}
	record, err := s.backend.Read(ctx, journalRefForRun(run, operationID))
	if err != nil {
		return nil, journalError(err)
	}
	return record, nil
}

func (s *OperationStore) broadcastLocked(key string, event *pb.SessionOperationEvent, terminal bool) {
	for subscriber := range s.subscribers[key] {
		select {
		case subscriber <- proto.Clone(event).(*pb.SessionOperationEvent):
		default:
			delete(s.subscribers[key], subscriber)
			close(subscriber)
		}
	}
	if !terminal {
		return
	}
	for subscriber := range s.subscribers[key] {
		delete(s.subscribers[key], subscriber)
		close(subscriber)
	}
}

// PruneTerminalJournals deletes terminal journals that exceed the configured
// TTL or per-Run count. It never touches non-terminal journals and treats each
// deletion as best effort.
func (s *OperationStore) PruneTerminalJournals(ctx context.Context, now time.Time) {
	if s == nil || s.backend == nil {
		return
	}
	summaries, err := s.backend.ListTerminal(ctx)
	if err != nil {
		klog.Errorf("list terminal session operation journals: %v", err)
		return
	}
	byRun := make(map[string][]JournalSummary)
	for _, summary := range summaries {
		if summary.Ref.RunUID == "" {
			continue
		}
		byRun[summary.Ref.RunUID] = append(byRun[summary.Ref.RunUID], summary)
	}
	for _, group := range byRun {
		sort.Slice(group, func(i, j int) bool {
			return group[i].TerminalAt.Before(group[j].TerminalAt)
		})
		remaining := group
		if s.retention.TerminalTTL > 0 {
			kept := make([]JournalSummary, 0, len(remaining))
			for _, summary := range remaining {
				if summary.TerminalAt.IsZero() || now.Sub(summary.TerminalAt) < s.retention.TerminalTTL {
					kept = append(kept, summary)
					continue
				}
				if err := s.backend.Delete(ctx, summary.Ref); err != nil {
					klog.Errorf("prune terminal session operation journal %s/%s: %v", summary.Ref.RunUID, summary.Ref.OperationID, err)
					kept = append(kept, summary)
				}
			}
			remaining = kept
		}
		if s.retention.MaxTerminalPerRun > 0 && len(remaining) > s.retention.MaxTerminalPerRun {
			for _, summary := range remaining[:len(remaining)-s.retention.MaxTerminalPerRun] {
				if err := s.backend.Delete(ctx, summary.Ref); err != nil {
					klog.Errorf("prune excess terminal session operation journal %s/%s: %v", summary.Ref.RunUID, summary.Ref.OperationID, err)
				}
			}
		}
	}
}

// RunJournalRetention periodically prunes terminal journals until ctx is
// canceled. It is a no-op when both retention limits are disabled.
func (s *OperationStore) RunJournalRetention(ctx context.Context) {
	if s == nil || (s.retention.TerminalTTL <= 0 && s.retention.MaxTerminalPerRun <= 0) {
		return
	}
	interval := s.retention.GCInterval
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.PruneTerminalJournals(ctx, s.nowTime())
		}
	}
}

func storedOperationEventsInRange(record *StoredOperation, afterSequence, throughSequence int64) ([]*pb.SessionOperationEvent, error) {
	if record == nil {
		return nil, status.Error(codes.NotFound, "session operation not found")
	}
	events := make([]*pb.SessionOperationEvent, 0, len(record.Events))
	for _, stored := range record.Events {
		if stored.Sequence <= afterSequence {
			continue
		}
		if throughSequence > 0 && stored.Sequence > throughSequence {
			break
		}
		event := &pb.SessionOperationEvent{}
		if err := proto.Unmarshal(stored.Value, event); err != nil {
			return nil, status.Errorf(codes.Internal, "decode stored session operation event: %v", err)
		}
		events = append(events, event)
	}
	return events, nil
}

func operationMemoryKey(run *v1alpha1.Run, operationID string) string {
	if run == nil {
		return operationID
	}
	return string(run.UID) + "/" + operationID
}

func journalError(err error) error {
	if errors.Is(err, ErrJournalNotFound) {
		return status.Error(codes.NotFound, "session operation journal not found")
	}
	return err
}
