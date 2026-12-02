package protodata

import (
	"fmt"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"workflowmvp/workflow/internal/model"
)

func Marshal(m proto.Message) (model.ProtoEnvelope, error) {
	b, e := proto.Marshal(m)
	if e != nil {
		return model.ProtoEnvelope{}, e
	}
	return model.ProtoEnvelope{TypeURL: "type.googleapis.com/" + string(m.ProtoReflect().Descriptor().FullName()), Data: b}, nil
}
func New(env model.ProtoEnvelope) (proto.Message, error) {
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
func Empty(typeURL string) (proto.Message, error) { return New(model.ProtoEnvelope{TypeURL: typeURL}) }

// Get returns scalar/list/message values through protobuf reflection. Paths use proto field names.
func Get(m proto.Message, path string) (any, error) {
	cur := m.ProtoReflect()
	parts := strings.Split(path, ".")
	for i, p := range parts {
		fd := cur.Descriptor().Fields().ByName(protoreflect.Name(p))
		if fd == nil {
			return nil, fmt.Errorf("protobuf field %q not found", p)
		}
		if !cur.Has(fd) && fd.HasPresence() {
			return nil, fmt.Errorf("protobuf field %q is not set", p)
		}
		v := cur.Get(fd)
		if i == len(parts)-1 {
			return value(v, fd), nil
		}
		if fd.Kind() != protoreflect.MessageKind {
			return nil, fmt.Errorf("%q is not a message", p)
		}
		cur = v.Message()
	}
	return nil, nil
}
func value(v protoreflect.Value, fd protoreflect.FieldDescriptor) any {
	if fd.IsList() {
		l := v.List()
		a := make([]any, l.Len())
		for i := range a {
			a[i] = scalar(l.Get(i), fd)
		}
		return a
	}
	return scalar(v, fd)
}
func scalar(v protoreflect.Value, fd protoreflect.FieldDescriptor) any {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return v.Bool()
	case protoreflect.StringKind:
		return v.String()
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind, protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return v.Int()
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return v.Uint()
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return v.Float()
	case protoreflect.EnumKind:
		return string(fd.Enum().Values().ByNumber(v.Enum()).Name())
	case protoreflect.BytesKind:
		return append([]byte(nil), v.Bytes()...)
	case protoreflect.MessageKind:
		return v.Message().Interface()
	default:
		return fmt.Sprint(v.Interface())
	}
}

func Set(m proto.Message, path string, x any) error {
	parts := strings.Split(path, ".")
	cur := m.ProtoReflect()
	for i, p := range parts {
		fd := cur.Descriptor().Fields().ByName(protoreflect.Name(p))
		if fd == nil {
			return fmt.Errorf("target protobuf field %q not found", p)
		}
		if i < len(parts)-1 {
			if fd.Kind() != protoreflect.MessageKind {
				return fmt.Errorf("target %q is not message", p)
			}
			cur = cur.Mutable(fd).Message()
			continue
		}
		pv, e := convert(x, fd)
		if e != nil {
			return fmt.Errorf("set %s: %w", path, e)
		}
		cur.Set(fd, pv)
	}
	return nil
}
func convert(x any, fd protoreflect.FieldDescriptor) (protoreflect.Value, error) {
	switch fd.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(fmt.Sprint(x)), nil
	case protoreflect.BoolKind:
		v, ok := x.(bool)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("want bool")
		}
		return protoreflect.ValueOfBool(v), nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind, protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		s := fmt.Sprint(x)
		v, e := strconv.ParseInt(s, 10, 64)
		return protoreflect.ValueOfInt64(v), e
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		s := fmt.Sprint(x)
		v, e := strconv.ParseUint(s, 10, 64)
		return protoreflect.ValueOfUint64(v), e
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		s := fmt.Sprint(x)
		v, e := strconv.ParseFloat(s, 64)
		return protoreflect.ValueOfFloat64(v), e
	case protoreflect.BytesKind:
		v, ok := x.([]byte)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("want bytes")
		}
		return protoreflect.ValueOfBytes(v), nil
	default:
		return protoreflect.Value{}, fmt.Errorf("unsupported target kind %s in MVP", fd.Kind())
	}
}
