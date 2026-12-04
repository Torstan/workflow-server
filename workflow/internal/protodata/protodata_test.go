package protodata

import (
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/typepb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestRoundTripAndReflection(t *testing.T) {
	e, err := Marshal(wrapperspb.String("hello"))
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(e)
	if err != nil {
		t.Fatal(err)
	}
	v, err := Get(m, "value")
	if err != nil || v != "hello" {
		t.Fatalf("v=%v err=%v", v, err)
	}
	out, err := Empty("type.googleapis.com/google.protobuf.StringValue")
	if err != nil {
		t.Fatal(err)
	}
	if err = Set(out, "value", "world"); err != nil {
		t.Fatal(err)
	}
	if out.(*wrapperspb.StringValue).Value != "world" {
		t.Fatal("set failed")
	}
}

func TestMarshalRequiresMessageType(t *testing.T) {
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
			envelope, err := Marshal(test.message)
			if test.wantType == "" {
				if err == nil {
					t.Fatalf("Marshal(%T) returned %+v, want a missing type error", test.message, envelope)
				}
				return
			}
			if err != nil || envelope.TypeURL != test.wantType || len(envelope.Data) != 0 {
				t.Fatalf("Marshal(%T) = %+v, %v, want empty %s", test.message, envelope, err, test.wantType)
			}
		})
	}
}

func TestGetValidatesFieldPathsAndValues(t *testing.T) {
	for _, test := range []struct {
		name    string
		message proto.Message
		path    string
		want    any
		wantErr string
	}{
		{"list_value", &fieldmaskpb.FieldMask{Paths: []string{"name"}}, "paths", []any{"name"}, ""},
		{"list_in_path", &structpb.ListValue{Values: []*structpb.Value{structpb.NewStringValue("name")}}, "values.string_value", nil, "values"},
		{"map_value", &structpb.Struct{Fields: map[string]*structpb.Value{"name": structpb.NewStringValue("name")}}, "fields", nil, "fields"},
		{"known_enum", &typepb.Field{Kind: typepb.Field_TYPE_INT32}, "kind", "TYPE_INT32", ""},
		{"unknown_enum", &typepb.Field{Kind: typepb.Field_Kind(123456)}, "kind", nil, "123456"},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := Get(test.message, test.path)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("Get(%q) = %v, %v, want an error mentioning %q", test.path, got, err, test.wantErr)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, test.want) {
				t.Fatalf("Get(%q) = %v, %v, want %v", test.path, got, err, test.want)
			}
		})
	}
}

func TestSetRejectsCollectionTargets(t *testing.T) {
	for _, test := range []struct {
		name    string
		message proto.Message
		path    string
		field   string
	}{
		{"list", &fieldmaskpb.FieldMask{}, "paths", "paths"},
		{"map_in_path", &structpb.Struct{}, "fields.string_value", "fields"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := Set(test.message, test.path, "name")
			if err == nil || !strings.Contains(err.Error(), test.field) {
				t.Fatalf("Set(%q) = %v, want a binding error for %q", test.path, err, test.field)
			}
		})
	}
}

func TestSetUsesTargetNumericWidth(t *testing.T) {
	for _, test := range []struct {
		name     string
		message  proto.Message
		input    string
		want     any
		overflow string
	}{
		{"int32", &wrapperspb.Int32Value{}, "2147483647", int32(2147483647), "2147483648"},
		{"uint32", &wrapperspb.UInt32Value{}, "4294967295", uint32(4294967295), "4294967296"},
		{"float32", &wrapperspb.FloatValue{}, "1.5", float32(1.5), "1e39"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Run("dynamic", func(t *testing.T) {
				desc := test.message.ProtoReflect().Descriptor()
				target := dynamicpb.NewMessage(desc)
				if err := Set(target, "value", test.input); err != nil {
					t.Fatal(err)
				}
				if got := target.Get(desc.Fields().ByName("value")).Interface(); got != test.want {
					t.Fatalf("value = %v (%T), want %v (%T)", got, got, test.want, test.want)
				}
			})
			t.Run("overflow", func(t *testing.T) {
				if err := Set(test.message, "value", test.overflow); err == nil {
					t.Fatalf("Set accepted out-of-range value %s", test.overflow)
				}
			})
		})
	}
}

func TestSetFloat32PreservesDoubleRounding(t *testing.T) {
	// The midpoint between 1 and the next float32 is exactly representable as a double.
	const midpoint = 1 + 0x1p-24
	value, err := Get(wrapperspb.Double(midpoint), "value")
	if err != nil {
		t.Fatal(err)
	}
	var target wrapperspb.FloatValue
	if err := Set(&target, "value", value); err != nil {
		t.Fatal(err)
	}
	if target.Value != 1 {
		t.Fatalf("bound float32 = %.17g, want 1", target.Value)
	}
}
