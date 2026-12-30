package codec

import (
	"encoding/json"
	"errors"
)

// JSON is the v1 JSON payload codec.
type JSON struct{}

var _ Codec = JSON{}

// Name returns the codec identifier used for JSON payloads.
func (JSON) Name() string {
	return "json"
}

// ContentType returns JSON's media type.
func (JSON) ContentType() string {
	return "application/json"
}

// Encode serializes v as JSON and returns an error if v cannot be encoded.
//
// It refuses a []byte and a Protocol Buffers message, which encoding/json would
// turn into a base64 string and into JSON that is not the canonical mapping.
// Use a json.RawMessage for a payload that is already JSON. Only v itself is
// checked, not the values inside it.
func (JSON) Encode(v any) ([]byte, error) {
	switch v.(type) {
	case []byte:
		return nil, errors.New("json codec: refusing a []byte payload: publish it with codec.Bytes, or as a json.RawMessage if it is JSON")
	case interface{ ProtoMessage() }:
		return nil, errors.New("json codec: refusing a Protocol Buffers message: publish it with the codec/protobuf codec")
	}
	return json.Marshal(v)
}

// Decode deserializes JSON into v. Unknown object fields are ignored, and
// malformed or incompatible input returns an error.
func (JSON) Decode(data []byte, v any) error {
	return json.Unmarshal(data, v)
}
