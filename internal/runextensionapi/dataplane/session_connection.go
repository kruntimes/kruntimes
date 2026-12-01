package dataplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/gorilla/websocket"

	"github.com/kruntimes/kruntimes/api/runextensionapi"
	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
)

// sessionConnectionFrame is one decoded client frame or its read error.
type sessionConnectionFrame struct {
	message runextensionapi.SessionConnectionFrame
	err     error
}
type sessionOperationReceiveResult struct {
	event *pb.SessionOperationEvent
	err   error
}

func readSessionConnectionFrames(connection *websocket.Conn, done <-chan struct{}) <-chan sessionConnectionFrame {
	frames := make(chan sessionConnectionFrame)
	go func() {
		defer close(frames)
		for {
			messageType, payload, err := connection.ReadMessage()
			if err == nil && messageType != websocket.TextMessage {
				err = errors.New("Session connection frames must be JSON text")
			}
			var message runextensionapi.SessionConnectionFrame
			if err == nil {
				message, err = decodeSessionConnectionMessage(payload)
			}
			select {
			case frames <- sessionConnectionFrame{message: message, err: err}:
			case <-done:
			}
			if err != nil {
				return
			}
		}
	}()
	return frames
}

func receiveSessionOperationEvents(ctx context.Context, stream pb.SessionRuntime_StreamSessionOperationClient) <-chan sessionOperationReceiveResult {
	events := make(chan sessionOperationReceiveResult)
	go func() {
		defer close(events)
		for {
			event, err := stream.Recv()
			select {
			case events <- sessionOperationReceiveResult{event: event, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return events
}

func decodeSessionConnectionMessage(payload []byte) (runextensionapi.SessionConnectionFrame, error) {
	var message runextensionapi.SessionConnectionFrame
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&message); err != nil {
		return runextensionapi.SessionConnectionFrame{}, fmt.Errorf("decode Session connection frame: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return runextensionapi.SessionConnectionFrame{}, errors.New("Session connection frame must contain one JSON value")
	}
	switch message.Type {
	case runextensionapi.SessionFrameTypeHeartbeat:
		if message.Operation != nil || message.OperationID != "" || message.IdempotencyKey != "" {
			return runextensionapi.SessionConnectionFrame{}, errors.New("heartbeat frame must not include operation data")
		}
	case runextensionapi.SessionFrameTypeSend:
		if message.Operation == nil || message.OperationID != "" {
			return runextensionapi.SessionConnectionFrame{}, errors.New("send frame requires operation and must not include operationID")
		}
	case runextensionapi.SessionFrameTypeCancel:
		if message.Operation != nil || message.OperationID == "" || message.IdempotencyKey != "" {
			return runextensionapi.SessionConnectionFrame{}, errors.New("cancel frame requires operationID only")
		}
	default:
		return runextensionapi.SessionConnectionFrame{}, fmt.Errorf("unsupported Session connection frame type %q", message.Type)
	}
	return message, nil
}
