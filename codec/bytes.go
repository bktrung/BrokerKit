package codec

import "fmt"

// Bytes passes an already encoded payload through unchanged. Encode accepts a
// []byte and Decode fills a *[]byte.
//
// MediaType is the content type sent with the payload, for example
// "application/avro". The zero value uses "application/octet-stream". Register
// one Bytes for each media type an application publishes or reads.
type Bytes struct {
	MediaType string
}

var _ Codec = Bytes{}

// Name returns "bytes" for the zero value and "bytes:" followed by MediaType
// otherwise, so codecs for different media types can be registered together.
func (b Bytes) Name() string {
	if b.MediaType == "" {
		return "bytes"
	}
	return "bytes:" + b.MediaType
}

// ContentType returns MediaType, or "application/octet-stream" when it is empty.
func (b Bytes) ContentType() string {
	if b.MediaType == "" {
		return "application/octet-stream"
	}
	return b.MediaType
}

// Encode returns a copy of v, which must be a []byte. The result is never nil.
func (Bytes) Encode(v any) ([]byte, error) {
	data, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("bytes codec: cannot encode %T, want []byte", v)
	}
	return append([]byte{}, data...), nil
}

// Decode stores a copy of data in v, which must be a non-nil *[]byte.
func (Bytes) Decode(data []byte, v any) error {
	target, ok := v.(*[]byte)
	if !ok || target == nil {
		return fmt.Errorf("bytes codec: cannot decode into %T, want a non-nil *[]byte", v)
	}
	*target = append([]byte{}, data...)
	return nil
}
