package session

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

// HistoryOperation describes a journal without returning the stored event data.
type HistoryOperation struct {
	OperationID  string
	UID          string
	CreatedAt    time.Time
	Terminal     bool
	LastSequence int64
}

// JournalHistory reads retained ConfigMap journals without contacting the owner
// runtimed or changing operation state. Reader must support Kubernetes pagination.
type JournalHistory struct {
	Reader client.Reader
}

// List returns a bounded page of journals from the Kubernetes list snapshot.
func (h JournalHistory) List(ctx context.Context, run *v1alpha1.Run, limit int64, pageToken string) ([]HistoryOperation, string, error) {
	ref := journalRefForRun(run, "")
	var continuation string
	if pageToken != "" {
		uid, token, ok := strings.Cut(pageToken, ":")
		if !ok || uid != ref.RunUID || token == "" {
			return nil, "", status.Error(codes.InvalidArgument, "invalid Session operation page token")
		}
		continuation = token
	}
	var journals corev1.ConfigMapList
	if err := h.Reader.List(ctx, &journals, client.InNamespace(ref.Namespace),
		client.MatchingLabels{journalLabel: "true", runUIDLabel: ref.RunUID},
		client.Limit(limit), client.Continue(continuation)); err != nil {
		if apierrors.IsBadRequest(err) {
			return nil, "", status.Error(codes.InvalidArgument, "invalid Session operation page token")
		}
		if apierrors.IsResourceExpired(err) {
			return nil, "", status.Error(codes.OutOfRange, "Session operation page token expired; restart the listing")
		}
		return nil, "", status.Error(codes.Unavailable, "list Session operation journals")
	}
	items := make([]HistoryOperation, 0, len(journals.Items))
	for i := range journals.Items {
		journal := &journals.Items[i]
		if !journalOwnedBy(journal, ref) {
			continue
		}
		record, err := decodeJournal(journal)
		if err != nil {
			return nil, "", status.Error(codes.Internal, "read Session operation journal")
		}
		ref.OperationID = record.OperationID
		if journal.Name != journalName(ref) {
			continue
		}
		items = append(items, HistoryOperation{
			OperationID: record.OperationID, UID: string(journal.UID), CreatedAt: record.CreatedAt,
			Terminal: record.Terminal, LastSequence: lastStoredSequence(record),
		})
	}
	if journals.Continue == "" {
		return items, "", nil
	}
	return items, ref.RunUID + ":" + journals.Continue, nil
}

// ReadEvents reads one page of an existing journal. A zero throughSequence
// means the current end; the caller can reuse a fixed cutoff across pages.
func (h JournalHistory) ReadEvents(ctx context.Context, run *v1alpha1.Run, operationID, operationUID string, afterSequence, throughSequence, limit int64) ([]*pb.SessionOperationEvent, int64, error) {
	ref := journalRefForRun(run, operationID)
	var journal corev1.ConfigMap
	if err := h.Reader.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: journalName(ref)}, &journal); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, 0, status.Error(codes.NotFound, "Session operation journal is no longer retained")
		}
		return nil, 0, status.Error(codes.Unavailable, "read Session operation journal")
	}
	if !journalOwnedBy(&journal, ref) || (operationUID != "" && string(journal.UID) != operationUID) {
		return nil, 0, status.Error(codes.NotFound, "Session operation journal is no longer retained")
	}
	record, err := decodeJournal(&journal)
	if err != nil || record.OperationID != operationID {
		return nil, 0, status.Error(codes.Internal, "read Session operation journal")
	}
	lastSequence := lastStoredSequence(record)
	if throughSequence > lastSequence {
		return nil, 0, status.Error(codes.InvalidArgument, "Session event range exceeds the retained sequence")
	}
	if throughSequence == 0 {
		throughSequence = lastSequence
	}
	if afterSequence >= throughSequence {
		return nil, 0, nil
	}
	var nextSequence int64
	if throughSequence-afterSequence > limit {
		nextSequence = afterSequence + limit
		throughSequence = nextSequence
	}
	events, err := storedOperationEventsInRange(record, afterSequence, throughSequence)
	if err != nil {
		return nil, 0, status.Error(codes.Internal, "decode Session operation journal events")
	}
	return events, nextSequence, nil
}

func journalOwnedBy(journal *corev1.ConfigMap, ref JournalRef) bool {
	for _, owner := range journal.OwnerReferences {
		if owner.APIVersion == v1alpha1.GroupVersion.String() && owner.Kind == "Run" && owner.Name == ref.RunName && string(owner.UID) == ref.RunUID {
			return true
		}
	}
	return false
}

func lastStoredSequence(record *StoredOperation) int64 {
	if len(record.Events) == 0 {
		return 0
	}
	return record.Events[len(record.Events)-1].Sequence
}
