package workflow

import (
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
)

// MarshalMessage encodes a protobuf message with its fully qualified type URL.
func MarshalMessage(m proto.Message) (ProtoEnvelope, error) {
	if m == nil {
		return ProtoEnvelope{}, errors.New("protobuf message is required")
	}
	// Generated nil messages still carry a descriptor and encode an empty payload.
	if dynamic, ok := m.(*dynamicpb.Message); ok && (dynamic == nil || dynamic.Descriptor() == nil) {
		return ProtoEnvelope{}, errors.New("protobuf message type is required")
	}
	b, e := proto.Marshal(m)
	if e != nil {
		return ProtoEnvelope{}, e
	}
	return ProtoEnvelope{TypeURL: "type.googleapis.com/" + string(m.ProtoReflect().Descriptor().FullName()), Data: b}, nil
}

// NewMessage creates a registered protobuf message and decodes the envelope data.
// An empty data payload creates the message with its default field values.
func NewMessage(env ProtoEnvelope) (proto.Message, error) {
	n := protoreflect.FullName(strings.TrimPrefix(env.TypeURL, "type.googleapis.com/"))
	mt, e := protoregistry.GlobalTypes.FindMessageByName(n)
	if e != nil {
		return nil, fmt.Errorf("protobuf type %q is not registered: %w", n, e)
	}
	m := mt.New().Interface()
	if len(env.Data) > 0 {
		if e = proto.Unmarshal(env.Data, m); e != nil {
			return nil, e
		}
	}
	return m, nil
}
