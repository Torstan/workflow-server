package protodata

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
	"workflowmvp/workflow/internal/model"
)

func Marshal(m proto.Message) (model.ProtoEnvelope, error) {
	if m == nil {
		return model.ProtoEnvelope{}, errors.New("protobuf message is required")
	}
	// Generated nil messages still carry a descriptor and encode an empty payload.
	if dynamic, ok := m.(*dynamicpb.Message); ok && (dynamic == nil || dynamic.Descriptor() == nil) {
		return model.ProtoEnvelope{}, errors.New("protobuf message type is required")
	}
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
		if fd.IsMap() {
			return nil, fmt.Errorf("protobuf field %q is a map", p)
		}
		if !cur.Has(fd) && fd.HasPresence() {
			return nil, fmt.Errorf("protobuf field %q is not set", p)
		}
		v := cur.Get(fd)
		if i == len(parts)-1 {
			return value(v, fd)
		}
		if fd.IsList() || fd.Kind() != protoreflect.MessageKind {
			return nil, fmt.Errorf("%q is not a message", p)
		}
		cur = v.Message()
	}
	return nil, nil
}
func value(v protoreflect.Value, fd protoreflect.FieldDescriptor) (any, error) {
	if fd.IsList() {
		l := v.List()
		a := make([]any, l.Len())
		for i := range a {
			item, err := scalar(l.Get(i), fd)
			if err != nil {
				return nil, err
			}
			a[i] = item
		}
		return a, nil
	}
	return scalar(v, fd)
}
func scalar(v protoreflect.Value, fd protoreflect.FieldDescriptor) (any, error) {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return v.Bool(), nil
	case protoreflect.StringKind:
		return v.String(), nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind, protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return v.Int(), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return v.Uint(), nil
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return v.Float(), nil
	case protoreflect.EnumKind:
		number := v.Enum()
		value := fd.Enum().Values().ByNumber(number)
		if value == nil {
			return nil, fmt.Errorf("protobuf field %q has unknown enum number %d", fd.Name(), number)
		}
		return string(value.Name()), nil
	case protoreflect.BytesKind:
		return append([]byte(nil), v.Bytes()...), nil
	case protoreflect.MessageKind:
		return v.Message().Interface(), nil
	default:
		return fmt.Sprint(v.Interface()), nil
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
		if fd.IsList() || fd.IsMap() {
			fieldPath := strings.Join(parts[:i+1], ".")
			return fmt.Errorf("target protobuf field %q is a list or map", fieldPath)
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
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		v, e := strconv.ParseInt(fmt.Sprint(x), 10, 32)
		return protoreflect.ValueOfInt32(int32(v)), e
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		v, e := strconv.ParseInt(fmt.Sprint(x), 10, 64)
		return protoreflect.ValueOfInt64(v), e
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		v, e := strconv.ParseUint(fmt.Sprint(x), 10, 32)
		return protoreflect.ValueOfUint32(uint32(v)), e
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		v, e := strconv.ParseUint(fmt.Sprint(x), 10, 64)
		return protoreflect.ValueOfUint64(v), e
	case protoreflect.FloatKind:
		input := fmt.Sprint(x)
		v, err := strconv.ParseFloat(input, 64)
		if err != nil {
			return protoreflect.Value{}, err
		}
		narrowed := float32(v)
		if math.IsInf(float64(narrowed), 0) && !math.IsInf(v, 0) {
			return protoreflect.Value{}, fmt.Errorf("float32 %q: %w", input, strconv.ErrRange)
		}
		return protoreflect.ValueOfFloat32(narrowed), nil
	case protoreflect.DoubleKind:
		v, e := strconv.ParseFloat(fmt.Sprint(x), 64)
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
