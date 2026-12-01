package runextensionapi

// Session connection frame types. These values are part of the private
// WebSocket protocol shared by the SDK and the aggregated Session API.
const (
	SessionFrameTypeSend      = "send"
	SessionFrameTypeCancel    = "cancel"
	SessionFrameTypeHeartbeat = "heartbeat"
)

// Operation event types emitted on a Session connection.
const (
	OperationEventTypeAccepted  = "accepted"
	OperationEventTypeOutput    = "output"
	OperationEventTypeProgress  = "progress"
	OperationEventTypeCompleted = "completed"
	OperationEventTypeFailed    = "failed"
)

// SessionConnectionFrame is one client message on a persistent Session
// connection. It is the wire contract shared by the SDK and the aggregated API
// server.
//
// A send frame carries Operation and may carry IdempotencyKey. A cancel frame
// carries OperationID. A heartbeat frame carries neither.
type SessionConnectionFrame struct {
	Type           string     `json:"type"`
	IdempotencyKey string     `json:"idempotencyKey,omitempty"`
	Operation      *Operation `json:"operation,omitempty"`
	OperationID    string     `json:"operationID,omitempty"`
}
