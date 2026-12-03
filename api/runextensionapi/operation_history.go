package runextensionapi

import (
	"context"
	"errors"
	"strconv"
	"time"
)

// SessionOperationSummary describes one retained operation at the time of listing.
type SessionOperationSummary struct {
	OperationID  string    `json:"operationID"`
	UID          string    `json:"uid"` // Identifies this retained record if its operation ID is reused.
	CreatedAt    time.Time `json:"createdAt"`
	Terminal     bool      `json:"terminal"`
	LastSequence int64     `json:"lastSequence"`
}

// ListSessionOperationsOptions selects a page from a Session Run's history.
type ListSessionOperationsOptions struct {
	RunUID    string
	Limit     int
	PageToken string
}

// SessionOperationPage contains one page of operation summaries in storage order.
type SessionOperationPage struct {
	Items         []SessionOperationSummary `json:"items"`
	NextPageToken string                    `json:"nextPageToken,omitempty"`
}

// ReadSessionOperationEventsOptions selects a range of retained events. A zero
// ThroughSequence reads through the latest retained event. OperationUID, when
// set, prevents accidentally reading an operation whose ID was reused.
type ReadSessionOperationEventsOptions struct {
	RunUID          string
	OperationUID    string
	AfterSequence   int64
	ThroughSequence int64
}

// SessionOperationEvents contains a bounded page of events. Pass NextSequence
// as AfterSequence to continue reading the range. Zero means the page is final.
type SessionOperationEvents struct {
	Events       []OperationEvent `json:"events"`
	NextSequence int64            `json:"nextSequence,omitempty"`
}

// ListOperations reads one page of retained operations from a Session Run.
func (s SessionsInterface) ListOperations(ctx context.Context, namespace, runName string, options ListSessionOperationsOptions) (*SessionOperationPage, error) {
	if err := requireRun(namespace, runName); err != nil {
		return nil, err
	}
	if options.Limit < 0 {
		return nil, errors.New("operation page limit cannot be negative")
	}
	request := s.client.sessionRequest(namespace, runName).Suffix("operations")
	if options.RunUID != "" {
		request.Param("runUID", options.RunUID)
	}
	if options.Limit > 0 {
		request.Param("limit", strconv.Itoa(options.Limit))
	}
	if options.PageToken != "" {
		request.Param("pageToken", options.PageToken)
	}
	body, err := s.client.do(ctx, request)
	if err != nil {
		return nil, err
	}
	var page SessionOperationPage
	if err := decodeResponse(body, &page); err != nil {
		return nil, err
	}
	return &page, nil
}

// ReadOperationEvents reads one bounded page of a retained operation's events.
func (s SessionsInterface) ReadOperationEvents(ctx context.Context, namespace, runName, operationID string, options ReadSessionOperationEventsOptions) (*SessionOperationEvents, error) {
	if err := requireRun(namespace, runName); err != nil {
		return nil, err
	}
	if operationID == "" {
		return nil, errors.New("Session operation ID is required")
	}
	if options.AfterSequence < 0 || options.ThroughSequence < 0 || (options.ThroughSequence > 0 && options.AfterSequence > options.ThroughSequence) {
		return nil, errors.New("invalid Session operation event range")
	}
	request := s.client.sessionRequest(namespace, runName).Suffix("operations", "events").Param("operationID", operationID)
	if options.RunUID != "" {
		request.Param("runUID", options.RunUID)
	}
	if options.OperationUID != "" {
		request.Param("operationUID", options.OperationUID)
	}
	if options.AfterSequence > 0 {
		request.Param("afterSequence", strconv.FormatInt(options.AfterSequence, 10))
	}
	if options.ThroughSequence > 0 {
		request.Param("throughSequence", strconv.FormatInt(options.ThroughSequence, 10))
	}
	body, err := s.client.do(ctx, request)
	if err != nil {
		return nil, err
	}
	var page SessionOperationEvents
	if err := decodeResponse(body, &page); err != nil {
		return nil, err
	}
	return &page, nil
}
