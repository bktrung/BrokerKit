package codec_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/codec"
)

func TestBytes_RoundTripCopiesThePayload(t *testing.T) {
	t.Parallel()

	avro := codec.Bytes{MediaType: "application/avro"}
	require.Equal(t, "application/octet-stream", codec.Bytes{}.ContentType())
	require.Equal(t, "application/avro", avro.ContentType())
	require.NotEqual(t, codec.Bytes{}.Name(), avro.Name())

	source := []byte{0x00, 0xff}
	encoded, err := avro.Encode(source)
	require.NoError(t, err)
	source[0] = 0x09
	require.Equal(t, []byte{0x00, 0xff}, encoded)

	var decoded []byte
	require.NoError(t, avro.Decode(encoded, &decoded))
	encoded[0] = 0x09
	require.Equal(t, []byte{0x00, 0xff}, decoded)
}

func TestBytes_RejectsOtherTypes(t *testing.T) {
	t.Parallel()

	_, err := codec.Bytes{}.Encode("text")
	require.ErrorContains(t, err, "cannot encode string")
	require.ErrorContains(t, codec.Bytes{}.Decode(nil, new(string)), "cannot decode into *string")
	require.Error(t, codec.Bytes{}.Decode(nil, (*[]byte)(nil)))
}
