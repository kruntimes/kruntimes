package runtimed

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	runtimev1 "github.com/kruntimes/kruntimes/api/runtime/v1"
	pb "github.com/kruntimes/kruntimes/api/runtimed/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
	"github.com/kruntimes/kruntimes/internal/runtimed/session"
)

const (
	defaultHistoryOperationLimit = 16
	maxHistoryOperationLimit     = 32
	maxHistoryEventsPerPage      = 16
)

// sessionHistoryServer validates the Run assignment and reads persisted
// journals. Every runtimed replica of the Runtime can serve these requests.
type sessionHistoryServer struct {
	pb.UnimplementedSessionHistoryServer
	sessionRun func(context.Context, *runtimev1.SessionIdentity) (*v1alpha1.Run, error)
	journal    session.JournalHistory
}

func (s *sessionHistoryServer) ListOperations(ctx context.Context, req *pb.ListOperationsRequest) (*pb.ListOperationsResponse, error) {
	limit := req.GetLimit()
	if limit < 0 || limit > maxHistoryOperationLimit {
		return nil, status.Error(codes.InvalidArgument, "Session operation page limit must be between 1 and 32")
	}
	if limit == 0 {
		limit = defaultHistoryOperationLimit
	}
	run, err := s.sessionRun(ctx, req.GetIdentity())
	if err != nil {
		return nil, err
	}
	if s.journal.Reader == nil {
		return nil, status.Error(codes.Unavailable, "Session operation history is not configured")
	}
	items, next, err := s.journal.List(ctx, run, int64(limit), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &pb.ListOperationsResponse{
		Items: make([]*pb.OperationSummary, 0, len(items)), NextPageToken: next,
	}
	for _, item := range items {
		summary := &pb.OperationSummary{
			OperationId: item.OperationID, Uid: item.UID, Terminal: item.Terminal, LastSequence: item.LastSequence,
		}
		if !item.CreatedAt.IsZero() {
			summary.CreatedAtUnixNano = proto.Int64(item.CreatedAt.UnixNano())
		}
		response.Items = append(response.Items, summary)
	}
	return response, nil
}

func (s *sessionHistoryServer) ReadOperationEvents(ctx context.Context, req *pb.ReadOperationEventsRequest) (*pb.ReadOperationEventsResponse, error) {
	if req.GetOperationId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Session operation ID is required")
	}
	after, through := req.GetAfterSequence(), req.GetThroughSequence()
	if after < 0 || through < 0 || (through > 0 && after > through) {
		return nil, status.Error(codes.InvalidArgument, "invalid Session operation event range")
	}
	run, err := s.sessionRun(ctx, req.GetIdentity())
	if err != nil {
		return nil, err
	}
	if s.journal.Reader == nil {
		return nil, status.Error(codes.Unavailable, "Session operation history is not configured")
	}
	events, next, err := s.journal.ReadEvents(ctx, run, req.GetOperationId(), req.GetOperationUid(), after, through, maxHistoryEventsPerPage)
	if err != nil {
		return nil, err
	}
	return &pb.ReadOperationEventsResponse{Events: events, NextSequence: next}, nil
}
