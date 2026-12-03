package krt

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"

	"github.com/kruntimes/kruntimes/sdk/go/sandbox"
)

func replaySessionHistory(ctx context.Context, opened *sandbox.Sandbox, format string, stdout, stderr io.Writer) error {
	var operations []sandbox.SessionOperationSummary
	for pageToken := ""; ; {
		page, err := opened.ListOperations(ctx, pageToken)
		if err != nil {
			return fmt.Errorf("list Session operation history: %w", err)
		}
		operations = append(operations, page.Items...)
		if page.NextPageToken == "" {
			break
		}
		pageToken = page.NextPageToken
	}
	slices.SortFunc(operations, func(a, b sandbox.SessionOperationSummary) int {
		if order := a.CreatedAt.Compare(b.CreatedAt); order != 0 {
			return order
		}
		return cmp.Compare(a.OperationID, b.OperationID)
	})

	for _, operation := range operations {
		if err := replaySessionHistoryOperation(ctx, opened, operation, format, stdout, stderr); err != nil {
			return fmt.Errorf("replay Session operation %s: %w", operation.OperationID, err)
		}
	}
	return nil
}

func replaySessionHistoryOperation(ctx context.Context, opened *sandbox.Sandbox, operation sandbox.SessionOperationSummary, format string, stdout, stderr io.Writer) error {
	if format == sessionOutputNDJSON {
		err := json.NewEncoder(stdout).Encode(struct {
			sandbox.SessionOperationSummary
			Type       string `json:"type"`
			Historical bool   `json:"historical"`
		}{SessionOperationSummary: operation, Type: "history_operation", Historical: true})
		if err != nil {
			return err
		}
	} else {
		state := "terminal"
		if !operation.Terminal {
			state = "incomplete"
		}
		if _, err := fmt.Fprintf(stderr, "Session history operation %s (%s)\n", operation.OperationID, state); err != nil {
			return err
		}
	}
	var after int64
	for after < operation.LastSequence {
		page, err := opened.ReadOperationEvents(ctx, operation, after)
		if err != nil {
			return err
		}
		for _, event := range page.Events {
			if event.Sequence != after+1 || event.Sequence > operation.LastSequence || event.OperationID != operation.OperationID {
				return fmt.Errorf("unexpected event at sequence %d", event.Sequence)
			}
			if err := renderHistoricalSessionEvent(event, format, stdout, stderr); err != nil {
				return err
			}
			after = event.Sequence
		}
		if after < operation.LastSequence && (len(page.Events) == 0 || page.NextSequence != after) {
			return fmt.Errorf("operation history ended at sequence %d, expected %d", after, operation.LastSequence)
		}
	}
	return nil
}

func renderHistoricalSessionEvent(event sandbox.OperationEvent, format string, stdout, stderr io.Writer) error {
	if format == sessionOutputNDJSON {
		return json.NewEncoder(stdout).Encode(struct {
			sandbox.OperationEvent
			Historical bool `json:"historical"`
		}{OperationEvent: event, Historical: true})
	}
	if event.Failed != nil {
		_, err := fmt.Fprintf(stderr, "Session operation failed (%d): %s\n", event.Failed.Code, event.Failed.Message)
		return err
	}
	if event.Completed != nil && event.Completed.Command != nil {
		command := event.Completed.Command
		if command.TimedOut {
			_, err := fmt.Fprintln(stderr, "Session command timed out")
			return err
		}
		_, err := fmt.Fprintf(stderr, "Session command exited with status %d\n", command.ExitCode)
		return err
	}
	return renderSessionEvent(event, format, true, stdout, stderr)
}
