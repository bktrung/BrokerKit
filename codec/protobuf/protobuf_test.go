package protobuf_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/codec/protobuf"
)

func TestCodec_RoundTrip(t *testing.T) {
	t.Parallel()

	var c protobuf.Codec
	require.Equal(t, "protobuf", c.Name())
	require.Equal(t, "application/protobuf", c.ContentType())

	encoded, err := c.Encode(wrapperspb.String("order-1"))
	require.NoError(t, err)
	decoded := wrapperspb.String("replaced")
	require.NoError(t, c.Decode(encoded, decoded))
	require.Equal(t, "order-1", decoded.GetValue())
}

func TestCodec_DefaultMessageEncodesToEmptyNonNilBody(t *testing.T) {
	t.Parallel()

	encoded, err := protobuf.Codec{}.Encode(wrapperspb.String(""))
	require.NoError(t, err)
	require.NotNil(t, encoded)
	require.Empty(t, encoded)

	decoded := wrapperspb.String("replaced")
	require.NoError(t, protobuf.Codec{}.Decode(nil, decoded))
	require.Empty(t, decoded.GetValue())
}

func TestCodec_RejectsValuesThatAreNotMessages(t *testing.T) {
	t.Parallel()

	var c protobuf.Codec
	var typedNil *wrapperspb.StringValue
	var dynamicNil *dynamicpb.Message
	var notMessage *struct{ ID string }
	for name, value := range map[string]any{
		"nil":                      nil,
		"struct":                   struct{ ID string }{ID: "order-1"},
		"typed nil":                typedNil,
		"dynamic nil":              dynamicNil,
		"pointer to other pointer": &notMessage,
		"nil pointer to pointer":   (**wrapperspb.StringValue)(nil),
	} {
		_, err := c.Encode(value)
		require.ErrorContains(t, err, "protobuf codec: cannot encode", name)
		require.ErrorContains(t, c.Decode([]byte{}, value), "protobuf codec: cannot decode", name)
	}
}

// brokerkit.Typed passes a pointer to its type parameter, which for a generated
// message is itself a pointer.
func TestCodec_DecodesIntoAPointerToAMessagePointer(t *testing.T) {
	t.Parallel()

	var decoded *wrapperspb.StringValue
	require.NoError(t, protobuf.Codec{}.Decode([]byte("\x0a\x05hello"), &decoded))
	require.Equal(t, "hello", decoded.GetValue())

	existing := decoded
	require.NoError(t, protobuf.Codec{}.Decode(nil, &decoded))
	require.Same(t, existing, decoded)
	require.Empty(t, decoded.GetValue())
}

func TestCodec_RejectsMalformedBody(t *testing.T) {
	t.Parallel()

	require.Error(t, protobuf.Codec{}.Decode([]byte{0xff}, &wrapperspb.StringValue{}))
}

func TestJSONCodecRefusesGeneratedMessages(t *testing.T) {
	t.Parallel()

	_, err := codec.JSON{}.Encode(wrapperspb.String("order-1"))
	require.ErrorContains(t, err, "codec/protobuf")
}
