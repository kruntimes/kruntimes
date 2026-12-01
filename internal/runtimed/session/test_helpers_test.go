package session

import (
	pb "github.com/kruntimes/kruntimes/api/runtime/v1"
)

func testAcceptedEvent(sequence int64, operationID string) *pb.SessionOperationEvent {
	return &pb.SessionOperationEvent{
		Sequence:    sequence,
		OperationId: operationID,
		Event: &pb.SessionOperationEvent_Accepted{
			Accepted: &pb.SessionOperationAccepted{OperationId: operationID},
		},
	}
}
