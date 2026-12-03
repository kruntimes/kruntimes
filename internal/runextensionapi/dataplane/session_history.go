package dataplane

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kruntimes/kruntimes/api/runextensionapi"
	pb "github.com/kruntimes/kruntimes/api/runtimed/v1"
	"github.com/kruntimes/kruntimes/api/v1alpha1"
)

// ServeSessionOperations lists retained operation summaries for an authorized Session Run.
func (s *Server) ServeSessionOperations(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run) {
	if !s.canReadSessionHistory(w, r, run) {
		return
	}
	query := r.URL.Query()
	var limit int32
	if value := query.Get("limit"); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 32)
		if err != nil || parsed < 1 {
			s.writeError(w, http.StatusBadRequest, "Session operation page limit must be between 1 and 32")
			return
		}
		limit = int32(parsed)
	}
	client, closer, err := s.sessionHistoryClient(r.Context(), run)
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	defer closer.Close()
	response, err := client.ListOperations(r.Context(), &pb.ListOperationsRequest{
		Identity: sessionIdentity(run), Limit: limit, PageToken: query.Get("pageToken"),
	})
	if err != nil {
		s.writeSessionHistoryError(w, err)
		return
	}
	items := response.GetItems()
	page := runextensionapi.SessionOperationPage{
		Items: make([]runextensionapi.SessionOperationSummary, 0, len(items)), NextPageToken: response.GetNextPageToken(),
	}
	for _, item := range items {
		summary := runextensionapi.SessionOperationSummary{
			OperationID: item.GetOperationId(), UID: item.GetUid(), Terminal: item.GetTerminal(), LastSequence: item.GetLastSequence(),
		}
		if item != nil && item.CreatedAtUnixNano != nil {
			summary.CreatedAt = time.Unix(0, item.GetCreatedAtUnixNano()).UTC()
		}
		page.Items = append(page.Items, summary)
	}
	s.writeJSON(w, http.StatusOK, page)
}

// ServeSessionOperationEvents reads one bounded page of retained events.
func (s *Server) ServeSessionOperationEvents(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run) {
	if !s.canReadSessionHistory(w, r, run) {
		return
	}
	query := r.URL.Query()
	operationID := query.Get("operationID")
	if operationID == "" {
		s.writeError(w, http.StatusBadRequest, "Session operation ID is required")
		return
	}
	after, afterErr := parseHistorySequence(query.Get("afterSequence"))
	through, throughErr := parseHistorySequence(query.Get("throughSequence"))
	if afterErr != nil || throughErr != nil || after < 0 || through < 0 || (through > 0 && after > through) {
		s.writeError(w, http.StatusBadRequest, "invalid Session operation event range")
		return
	}
	client, closer, err := s.sessionHistoryClient(r.Context(), run)
	if err != nil {
		s.writeGatewayError(w, err)
		return
	}
	defer closer.Close()
	response, err := client.ReadOperationEvents(r.Context(), &pb.ReadOperationEventsRequest{
		Identity: sessionIdentity(run), OperationId: operationID, OperationUid: query.Get("operationUID"),
		AfterSequence: after, ThroughSequence: through,
	})
	if err != nil {
		s.writeSessionHistoryError(w, err)
		return
	}
	events := response.GetEvents()
	page := runextensionapi.SessionOperationEvents{
		Events: make([]runextensionapi.OperationEvent, 0, len(events)), NextSequence: response.GetNextSequence(),
	}
	for _, event := range events {
		response, err := newSessionOperationEventResponse(event)
		if err != nil {
			s.writeError(w, http.StatusInternalServerError, "invalid retained Session operation event")
			return
		}
		response.OperationID = operationID
		page.Events = append(page.Events, response)
	}
	s.writeJSON(w, http.StatusOK, page)
}

func (s *Server) canReadSessionHistory(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run) bool {
	w.Header().Set("Cache-Control", "no-store")
	if run.UID == "" {
		s.writeError(w, http.StatusServiceUnavailable, "Session operation history is not configured")
		return false
	}
	if uid := r.URL.Query().Get("runUID"); uid != "" && uid != string(run.UID) {
		s.writeError(w, http.StatusNotFound, "Session Run has been replaced")
		return false
	}
	return true
}

func (s *Server) sessionHistoryClient(ctx context.Context, run *v1alpha1.Run) (pb.SessionHistoryClient, io.Closer, error) {
	if s.SessionHistoryDialer == nil {
		return nil, nil, status.Error(codes.Unavailable, "Session operation history is not configured")
	}
	client, closer, err := s.SessionHistoryDialer.DialSessionHistory(ctx, s.runtimeServiceAddress(run))
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "dial Runtime Service: %v", err)
	}
	return client, closer, nil
}

func (s *Server) writeSessionHistoryError(w http.ResponseWriter, err error) {
	switch status.Code(err) {
	case codes.OutOfRange:
		s.writeError(w, http.StatusGone, status.Convert(err).Message())
	case codes.Unimplemented:
		s.writeError(w, http.StatusServiceUnavailable, "Session operation history is unavailable on this Runtime")
	default:
		s.writeGatewayError(w, err)
	}
}

func parseHistorySequence(value string) (int64, error) {
	if value == "" {
		return 0, nil
	}
	return strconv.ParseInt(value, 10, 64)
}
