package protodata

import (
	"google.golang.org/protobuf/types/known/wrapperspb"
	"testing"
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
