package staffetta

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
)

// Codec encodes and decodes message payloads. A codec enforces its own limits
// when it decodes, and its errors must not quote the payload.
type Codec interface {
	ContentType() string
	Encode(value any) ([]byte, error)
	Decode(payload []byte, value any) error
}

// Limits bounds payload size and JSON nesting depth.
type Limits struct {
	MaxPayloadBytes int
	MaxDepth        int
}

// DefaultLimits returns the default 1 MiB payload and 64 level limits.
func DefaultLimits() Limits {
	return Limits{MaxPayloadBytes: 1 << 20, MaxDepth: 64}
}

func normalizeLimits(limits Limits) Limits {
	defaults := DefaultLimits()
	if limits.MaxPayloadBytes <= 0 {
		limits.MaxPayloadBytes = defaults.MaxPayloadBytes
	}
	if limits.MaxDepth <= 0 {
		limits.MaxDepth = defaults.MaxDepth
	}
	return limits
}

// JSONCodec is the default encoding/json/v2 codec.
type JSONCodec struct {
	limits Limits
}

// NewJSONCodec returns a JSON codec with the given limits.
func NewJSONCodec(limits Limits) *JSONCodec {
	return &JSONCodec{limits: normalizeLimits(limits)}
}

// ContentType returns the JSON content type.
func (c *JSONCodec) ContentType() string { return "application/json" }

// Encode renders a value as JSON and enforces the payload limits.
func (c *JSONCodec) Encode(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, errors.New("staffetta: encode payload failed")
	}
	if len(data) > c.limits.MaxPayloadBytes {
		return nil, fmt.Errorf("staffetta: payload is %d bytes; limit is %d bytes", len(data), c.limits.MaxPayloadBytes)
	}
	if err := checkDepth(data, c.limits.MaxDepth); err != nil {
		return nil, err
	}
	return data, nil
}

// Decode checks the payload size and JSON depth before filling value.
func (c *JSONCodec) Decode(payload []byte, value any) error {
	if len(payload) > c.limits.MaxPayloadBytes {
		return fmt.Errorf("staffetta: payload is %d bytes; limit is %d bytes", len(payload), c.limits.MaxPayloadBytes)
	}
	if err := checkDepth(payload, c.limits.MaxDepth); err != nil {
		return err
	}
	if err := json.Unmarshal(payload, value); err != nil {
		if _, ok := errors.AsType[*json.SemanticError](err); ok {
			return errors.New("staffetta: decode payload: JSON does not match the message type")
		}
		return errors.New("staffetta: decode payload: invalid JSON")
	}
	return nil
}

func checkDepth(payload []byte, maxDepth int) error {
	decoder := jsontext.NewDecoder(bytes.NewReader(payload))
	depth := 0
	for {
		token, err := decoder.ReadToken()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return errors.New("staffetta: decode payload: invalid JSON")
		}
		switch token.Kind() {
		case jsontext.KindBeginObject, jsontext.KindBeginArray:
			depth++
			if depth > maxDepth {
				return fmt.Errorf("staffetta: payload nesting depth exceeds limit %d", maxDepth)
			}
		case jsontext.KindEndObject, jsontext.KindEndArray:
			depth--
		case jsontext.KindInvalid, jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue, jsontext.KindString, jsontext.KindNumber:
		}
	}
}
