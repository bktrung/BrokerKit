package codec_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/codec"
)

func TestBytes_NameAndContentTypeFollowMediaType(t *testing.T) {
	t.Parallel()

	require.Equal(t, "bytes", codec.Bytes{}.Name())
	require.Equal(t, "application/octet-stream", codec.Bytes{}.ContentType())
	avro := codec.Bytes{MediaType: "application/avro"}
	require.Equal(t, "bytes:application/avro", avro.Name())
	require.Equal(t, "application/avro", avro.ContentType())
}

func TestBytes_RoundTripCopiesThePayload(t *testing.T) {
	t.Parallel()

	source := []byte{0x00, 0xff, 0x01}
	encoded, err := codec.Bytes{}.Encode(source)
	require.NoError(t, err)
	source[0] = 0x09
	require.Equal(t, []byte{0x00, 0xff, 0x01}, encoded)

	var decoded []byte
	require.NoError(t, codec.Bytes{}.Decode(encoded, &decoded))
	encoded[0] = 0x09
	require.Equal(t, []byte{0x00, 0xff, 0x01}, decoded)
}

func TestBytes_EmptyPayloadIsNotNil(t *testing.T) {
	t.Parallel()

	encoded, err := codec.Bytes{}.Encode([]byte(nil))
	require.NoError(t, err)
	require.NotNil(t, encoded)
	require.Empty(t, encoded)
}

func TestBytes_RejectsOtherTypes(t *testing.T) {
	t.Parallel()

	_, err := codec.Bytes{}.Encode("text")
	require.ErrorContains(t, err, "cannot encode string")
	var text string
	require.ErrorContains(t, codec.Bytes{}.Decode([]byte("x"), &text), "cannot decode into *string")
	require.Error(t, codec.Bytes{}.Decode([]byte("x"), (*[]byte)(nil)))
}
