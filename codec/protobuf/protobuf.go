// Package protobuf provides a BrokerKit payload codec for Protocol Buffers
// messages in the binary wire format.
package protobuf

import (
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/bktrung/brokerkit/codec"
)

// Codec encodes and decodes generated Protocol Buffers messages.
//
// The binary format does not record which message type produced it, and
// decoding into a different type can succeed with wrong values. Use one
// message type for each event type.
type Codec struct{}

var _ codec.Codec = Codec{}

// Name returns "protobuf".
func (Codec) Name() string {
	return "protobuf"
}

// ContentType returns "application/protobuf".
func (Codec) ContentType() string {
	return "application/protobuf"
}

// Encode serializes v, which must be a non-nil proto.Message.
func (Codec) Encode(v any) ([]byte, error) {
	message, err := messageOf(v)
	if err != nil {
		return nil, fmt.Errorf("protobuf codec: cannot encode: %w", err)
	}
	return proto.Marshal(message)
}

// Decode replaces the contents of v with the message in data. v must be a
// non-nil proto.Message or a non-nil pointer to one, such as a **pb.Order. A nil
// message behind such a pointer is allocated, so a handler built with
// brokerkit.Typed can take a *pb.Order.
func (Codec) Decode(data []byte, v any) error {
	message, err := messageOf(decodeTarget(v))
	if err != nil {
		return fmt.Errorf("protobuf codec: cannot decode: %w", err)
	}
	return proto.Unmarshal(data, message)
}

// decodeTarget returns the message that v points to when v is a pointer to a
// message pointer, and v itself otherwise.
func decodeTarget(v any) any {
	target := reflect.ValueOf(v)
	if target.Kind() != reflect.Pointer || target.IsNil() {
		return v
	}
	inner := target.Elem()
	if inner.Kind() != reflect.Pointer || !inner.Type().Implements(reflect.TypeFor[proto.Message]()) {
		return v
	}
	if inner.IsNil() {
		inner.Set(reflect.New(inner.Type().Elem()))
	}
	return inner.Interface()
}

// messageOf rejects a typed nil too: marshalling one would publish an empty
// body with no error, and decoding into one would panic. The pointer is checked
// before ProtoReflect, which panics later for a nil *dynamicpb.Message.
func messageOf(v any) (proto.Message, error) {
	message, ok := v.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("%T is not a proto.Message", v)
	}
	if value := reflect.ValueOf(v); value.Kind() == reflect.Pointer && value.IsNil() || !message.ProtoReflect().IsValid() {
		return nil, fmt.Errorf("%T is nil", v)
	}
	return message, nil
}
