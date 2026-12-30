package codec_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/codec"
)

func TestJSON_RoundTripsThroughAnyAndTypedStruct(t *testing.T) {
	t.Parallel()

	var jsonCodec codec.JSON
	require.Equal(t, "json", jsonCodec.Name())
	require.Equal(t, "application/json", jsonCodec.ContentType())

	var decodedAny map[string]any
	body := []byte(`{"order_id":"ORD-1","amount":42}`)
	require.NoError(t, jsonCodec.Decode(body, &decodedAny))
	encoded, err := jsonCodec.Encode(decodedAny)
	require.NoError(t, err)
	require.JSONEq(t, string(body), string(encoded))

	type order struct {
		OrderID string `json:"order_id"`
		Amount  int    `json:"amount"`
	}

	var decodedTyped order
	require.NoError(t, jsonCodec.Decode(body, &decodedTyped))
	require.Equal(t, order{OrderID: "ORD-1", Amount: 42}, decodedTyped)
	encoded, err = jsonCodec.Encode(decodedTyped)
	require.NoError(t, err)
	require.JSONEq(t, string(body), string(encoded))
}

func TestJSON_DecodeIgnoresUnknownFields(t *testing.T) {
	t.Parallel()

	var decoded struct {
		ID string `json:"id"`
	}

	err := (codec.JSON{}).Decode([]byte("{\"id\":\"evt-1\",\"future\":true}"), &decoded)
	require.NoError(t, err)
	require.Equal(t, "evt-1", decoded.ID)
}

func TestJSON_DecodeErrorIsUnclassified(t *testing.T) {
	t.Parallel()

	var decoded map[string]any
	err := (codec.JSON{}).Decode([]byte(`{"malformed"`), &decoded)
	require.Error(t, err)
	require.False(t, brokerkit.IsTerminal(err))
}

func FuzzJSONDecode(f *testing.F) {
	f.Add([]byte(`{"order_id":"ORD-1","amount":42}`))
	f.Add([]byte(`{"id":"evt-1","future":true}`))
	f.Add([]byte(`{"malformed"`))
	f.Add([]byte(`null`))
	f.Add([]byte(`[]`))

	f.Fuzz(func(t *testing.T, data []byte) {
		var decodedAny map[string]any
		_ = (codec.JSON{}).Decode(data, &decodedAny)

		var decodedStruct struct {
			ID      string `json:"id"`
			OrderID string `json:"order_id"`
			Amount  int    `json:"amount"`
		}
		_ = (codec.JSON{}).Decode(data, &decodedStruct)
	})
}

type protoShaped struct{}

func (*protoShaped) ProtoMessage() {}

func TestJSON_EncodeRefusesPayloadsMeantForAnotherCodec(t *testing.T) {
	t.Parallel()

	_, err := codec.JSON{}.Encode([]byte(`{"id":"evt-1"}`))
	require.ErrorContains(t, err, "codec.Bytes")
	_, err = codec.JSON{}.Encode(&protoShaped{})
	require.ErrorContains(t, err, "codec/protobuf")

	raw, err := codec.JSON{}.Encode(json.RawMessage(`{"id":"evt-1"}`))
	require.NoError(t, err)
	require.JSONEq(t, `{"id":"evt-1"}`, string(raw))
}
