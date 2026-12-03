package sandbox

import (
	"context"
	"time"

	"github.com/kruntimes/kruntimes/api/runextensionapi"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

// Session is one replaceable, persistent connection to a ready Sandbox. It is
// the reusable Run extension API Session type. Closing it does not terminate
// the Sandbox or release Runtime capacity.
type Session = runextensionapi.SessionExecutor

// SessionOperationSummary describes one retained operation at listing time.
type SessionOperationSummary = runextensionapi.SessionOperationSummary

// SessionOperationPage contains one page of retained operation summaries.
type SessionOperationPage = runextensionapi.SessionOperationPage

// SessionOperationEvents contains one page of retained events.
type SessionOperationEvents = runextensionapi.SessionOperationEvents

// ListOperations returns one page of the opened Sandbox's retained operations.
func (s *Sandbox) ListOperations(ctx context.Context, pageToken string) (*SessionOperationPage, error) {
	if s == nil || s.client == nil || s.run == nil {
		return nil, &StateError{Message: "Sandbox is not available"}
	}
	return s.client.extension.Sessions().ListOperations(ctx, s.run.Namespace, s.run.Name, runextensionapi.ListSessionOperationsOptions{
		RunUID: string(s.run.UID), PageToken: pageToken,
	})
}

// ReadOperationEvents returns one page through the last sequence seen when the
// operation was listed. Pass the page's NextSequence to continue reading.
func (s *Sandbox) ReadOperationEvents(ctx context.Context, operation SessionOperationSummary, afterSequence int64) (*SessionOperationEvents, error) {
	if s == nil || s.client == nil || s.run == nil {
		return nil, &StateError{Message: "Sandbox is not available"}
	}
	if operation.LastSequence == 0 {
		return &SessionOperationEvents{Events: []OperationEvent{}}, nil
	}
	return s.client.extension.Sessions().ReadOperationEvents(ctx, s.run.Namespace, s.run.Name, operation.OperationID, runextensionapi.ReadSessionOperationEventsOptions{
		RunUID: string(s.run.UID), OperationUID: operation.UID,
		AfterSequence: afterSequence, ThroughSequence: operation.LastSequence,
	})
}

// OpenSession opens a persistent, authenticated connection to this ready
// Sandbox through the Kubernetes aggregated Session API. It does not create a
// Run or acquire capacity.
func (s *Sandbox) OpenSession(ctx context.Context) (*Session, error) {
	if s == nil || s.client == nil {
		return nil, &StateError{Message: "Sandbox is not available"}
	}
	if s.run == nil || s.run.Spec.Mode.Session == nil {
		return nil, &StateError{Message: "Session Run is not available"}
	}
	if s.run.Status.Phase != v1alpha1.RunReady {
		return nil, &StateError{Run: s.run.DeepCopy(), Message: "Session Run is not ready"}
	}
	return s.client.extension.Sessions().NewExecutor(ctx, s.run.Namespace, s.run.Name, &runextensionapi.SessionOptions{
		HeartbeatInterval: sessionHeartbeatInterval(s.run),
	})
}

func sessionHeartbeatInterval(run *v1alpha1.Run) time.Duration {
	if run == nil || run.Spec.Mode.Session == nil || run.Spec.Mode.Session.LeaseTimeoutSeconds == nil || *run.Spec.Mode.Session.LeaseTimeoutSeconds <= 0 {
		return 0
	}
	interval := time.Duration(*run.Spec.Mode.Session.LeaseTimeoutSeconds) * time.Second / 3
	return min(max(interval, 100*time.Millisecond), 30*time.Second)
}
