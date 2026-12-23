package staffetta

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"
	"uuid"
)

// Envelope is the wire form of one typed message.
type Envelope struct {
	CreatedAt     time.Time
	TraceContext  map[string]string
	Headers       map[string]string
	Name          string
	ContentType   string
	Payload       []byte
	Version       int
	Attempt       int
	ID            uuid.UUID
	CorrelationID uuid.UUID
	CausationID   uuid.UUID
}

// Validate checks the envelope fields before decoding.
func (e Envelope) Validate() error {
	if e.ID == uuid.Nil() {
		return errors.New("staffetta: envelope id must not be nil")
	}
	if !validWireName(e.Name) {
		return errors.New("staffetta: envelope name is invalid")
	}
	if e.Version < 1 {
		return errors.New("staffetta: envelope version must be at least 1")
	}
	if e.CreatedAt.IsZero() {
		return errors.New("staffetta: envelope creation time is missing")
	}
	if e.Attempt < 0 {
		return errors.New("staffetta: envelope attempt must not be negative")
	}
	if strings.TrimSpace(e.ContentType) == "" {
		return errors.New("staffetta: envelope content type is missing")
	}
	for key := range e.Headers {
		if strings.TrimSpace(key) == "" {
			return errors.New("staffetta: envelope header key must not be empty")
		}
	}
	for key, value := range e.TraceContext {
		if strings.TrimSpace(key) == "" {
			return errors.New("staffetta: envelope trace context key must not be empty")
		}
		if strings.TrimSpace(value) == "" {
			return errors.New("staffetta: envelope trace context value must not be empty")
		}
	}
	if len(e.Payload) == 0 {
		return errors.New("staffetta: envelope payload is missing")
	}
	return nil
}

// String renders the envelope without payload or header values.
func (e Envelope) String() string {
	return fmt.Sprintf(
		"Envelope{ID:%s Name:%s Version:%d CorrelationID:%s CausationID:%s CreatedAt:%s Attempt:%d ContentType:%s Payload:<redacted> Headers:<redacted> TraceContext:<redacted>}",
		e.ID, e.Name, e.Version, e.CorrelationID, e.CausationID, e.CreatedAt.Format(time.RFC3339Nano), e.Attempt, e.ContentType,
	)
}

// GoString renders the envelope for %#v without payload or header values.
func (e Envelope) GoString() string { return e.String() }

// Format writes the redacted form for every verb. Without it, verbs such as %d
// would print the payload bytes.
func (e Envelope) Format(state fmt.State, _ rune) {
	_, _ = io.WriteString(state, e.String())
}

// LogValue renders the envelope for slog without payload or header values.
func (e Envelope) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("id", e.ID.String()),
		slog.String("name", e.Name),
		slog.Int("version", e.Version),
		slog.String("content_type", e.ContentType),
		slog.Int("attempt", e.Attempt),
		slog.String("payload", "<redacted>"),
		slog.String("headers", "<redacted>"),
		slog.String("trace_context", "<redacted>"),
	)
}

// IDSource produces a fresh envelope ID.
type IDSource func() uuid.UUID

// Clock returns the creation time of an envelope.
type Clock func() time.Time

// EnvelopeOptions configures envelope creation. With a custom Codec, a
// positive Limits.MaxPayloadBytes still bounds the encoded payload; the codec
// enforces everything else, including depth.
type EnvelopeOptions struct {
	Codec  Codec
	NewID  IDSource
	Now    Clock
	Limits Limits
}

// DefaultEnvelopeOptions returns the defaults: JSON, 1 MiB, 64 levels, uuid.New and time.Now.
func DefaultEnvelopeOptions() EnvelopeOptions {
	return EnvelopeOptions{
		Limits: DefaultLimits(),
		NewID:  uuid.New,
		Now:    func() time.Time { return time.Now().UTC() },
	}
}

// NewEnvelope encodes a command or query message into an envelope.
func NewEnvelope[M, R any](c Contract[M, R], message M, options EnvelopeOptions) (Envelope, error) {
	return newEnvelope(c.Name(), c.Version(), message, options)
}

// NewEventEnvelope encodes an event message into an envelope.
func NewEventEnvelope[M any](c EventContract[M], message M, options EnvelopeOptions) (Envelope, error) {
	return newEnvelope(c.Name(), c.Version(), message, options)
}

func newEnvelope(name string, version int, message any, options EnvelopeOptions) (Envelope, error) {
	codec := options.Codec
	if codec == nil {
		codec = NewJSONCodec(options.Limits)
	}
	payload, err := codec.Encode(message)
	if err != nil {
		return Envelope{}, err
	}
	if limit := options.Limits.MaxPayloadBytes; limit > 0 && len(payload) > limit {
		return Envelope{}, fmt.Errorf("staffetta: payload is %d bytes; limit is %d bytes", len(payload), limit)
	}
	newID := options.NewID
	if newID == nil {
		newID = uuid.New
	}
	now := options.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	id := newID()
	envelope := Envelope{
		ID:            id,
		Name:          name,
		Version:       version,
		CorrelationID: id,
		CreatedAt:     now().UTC(),
		ContentType:   codec.ContentType(),
		Payload:       payload,
	}
	if err := envelope.Validate(); err != nil {
		return Envelope{}, err
	}
	return envelope, nil
}

// Decode checks the envelope against a contract and fills the message.
func Decode[M, R any](e Envelope, c Contract[M, R], codec Codec) (M, error) {
	var zero M
	if codec == nil {
		codec = NewJSONCodec(DefaultLimits())
	}
	if err := validateEnvelope(e, c.Name(), c.Version(), codec); err != nil {
		return zero, err
	}
	var message M
	if err := codec.Decode(e.Payload, &message); err != nil {
		return zero, err
	}
	return message, nil
}

// DecodeEvent checks the envelope against an event contract and fills the message.
func DecodeEvent[M any](e Envelope, c EventContract[M], codec Codec) (M, error) {
	var zero M
	if codec == nil {
		codec = NewJSONCodec(DefaultLimits())
	}
	if err := validateEnvelope(e, c.Name(), c.Version(), codec); err != nil {
		return zero, err
	}
	var message M
	if err := codec.Decode(e.Payload, &message); err != nil {
		return zero, err
	}
	return message, nil
}

func validateEnvelope(e Envelope, name string, version int, codec Codec) error {
	if err := e.Validate(); err != nil {
		return err
	}
	if e.Name != name {
		return errors.New("staffetta: envelope name does not match contract")
	}
	if e.Version != version {
		return fmt.Errorf("staffetta: envelope version %d does not match contract version %d", e.Version, version)
	}
	if e.ContentType != codec.ContentType() {
		return errors.New("staffetta: envelope content type does not match codec")
	}
	return nil
}
