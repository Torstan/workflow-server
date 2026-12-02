package workflow

import (
	"google.golang.org/protobuf/proto"
	"workflowmvp/workflow/internal/protodata"
)

// MarshalMessage encodes a protobuf message with its fully qualified type URL.
func MarshalMessage(m proto.Message) (ProtoEnvelope, error) {
	return protodata.Marshal(m)
}

// NewMessage creates a registered protobuf message and decodes the envelope data.
// An empty data payload creates the message with its default field values.
func NewMessage(env ProtoEnvelope) (proto.Message, error) {
	return protodata.New(env)
}
