package dataplane

import "testing"

func TestDecodeSessionConnectionMessage(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantErr bool
	}{
		{name: "send", payload: `{"type":"send","idempotencyKey":"turn-1","operation":{"command":{"shell":"pwd"}}}`},
		{name: "cancel", payload: `{"type":"cancel","operationID":"operation-1"}`},
		{name: "heartbeat", payload: `{"type":"heartbeat"}`},
		{name: "unknown field", payload: `{"type":"cancel","operationID":"operation-1","extra":true}`, wantErr: true},
		{name: "send without operation", payload: `{"type":"send"}`, wantErr: true},
		{name: "cancel with operation", payload: `{"type":"cancel","operationID":"operation-1","operation":{}}`, wantErr: true},
		{name: "heartbeat with operation", payload: `{"type":"heartbeat","operation":{}}`, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			message, err := decodeSessionConnectionMessage([]byte(test.payload))
			if (err != nil) != test.wantErr {
				t.Fatalf("decode error = %v, wantErr %v", err, test.wantErr)
			}
			if err != nil {
				return
			}
			switch test.name {
			case "send":
				if message.Operation == nil || message.Operation.Command == nil || message.Operation.Command.Shell != "pwd" {
					t.Fatalf("send operation = %#v", message.Operation)
				}
			case "cancel":
				if message.OperationID != "operation-1" {
					t.Fatalf("cancel operation ID = %q", message.OperationID)
				}
			case "heartbeat":
				if message.Operation != nil || message.OperationID != "" {
					t.Fatalf("heartbeat frame = %#v", message)
				}
			}
		})
	}
}
