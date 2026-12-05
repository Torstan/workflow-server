package workflow

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestMarshalAndNewMessage(t *testing.T) {
	e, err := MarshalMessage(wrapperspb.String("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if m, err := NewMessage(e); err != nil || m.(*wrapperspb.StringValue).Value != "hello" {
		t.Fatalf("round-trip = %#v, %v", m, err)
	}

	const stringType = "type.googleapis.com/google.protobuf.StringValue"
	var emptyString *wrapperspb.StringValue
	for _, tc := range []struct {
		msg      proto.Message
		wantType string
	}{
		{nil, ""},
		{(*dynamicpb.Message)(nil), ""},
		{&dynamicpb.Message{}, ""},
		{emptyString, stringType},
		{dynamicpb.NewMessage(emptyString.ProtoReflect().Descriptor()), stringType},
	} {
		got, err := MarshalMessage(tc.msg)
		if (tc.wantType == "") != (err != nil) || (tc.wantType != "" && (got.TypeURL != tc.wantType || len(got.Data) != 0)) {
			t.Errorf("MarshalMessage(%T) = %+v, %v, want type=%q", tc.msg, got, err, tc.wantType)
		}
	}
}
