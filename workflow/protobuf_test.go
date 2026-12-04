package workflow

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestRoundTrip(t *testing.T) {
	e, err := MarshalMessage(wrapperspb.String("hello"))
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewMessage(e)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := m.(*wrapperspb.StringValue)
	if !ok || got.Value != "hello" {
		t.Fatalf("decoded = %#v, want StringValue(hello)", m)
	}
}

func TestMarshalMessageRequiresMessageType(t *testing.T) {
	const stringType = "type.googleapis.com/google.protobuf.StringValue"
	var emptyString *wrapperspb.StringValue
	for _, test := range []struct {
		name     string
		message  proto.Message
		wantType string
	}{
		{"nil_interface", nil, ""},
		{"nil_dynamic", (*dynamicpb.Message)(nil), ""},
		{"zero_dynamic", &dynamicpb.Message{}, ""},
		{"nil_generated", emptyString, stringType},
		{"empty_dynamic", dynamicpb.NewMessage(emptyString.ProtoReflect().Descriptor()), stringType},
	} {
		t.Run(test.name, func(t *testing.T) {
			envelope, err := MarshalMessage(test.message)
			if test.wantType == "" {
				if err == nil {
					t.Fatalf("MarshalMessage(%T) returned %+v, want a missing type error", test.message, envelope)
				}
				return
			}
			if err != nil || envelope.TypeURL != test.wantType || len(envelope.Data) != 0 {
				t.Fatalf("MarshalMessage(%T) = %+v, %v, want empty %s", test.message, envelope, err, test.wantType)
			}
		})
	}
}
