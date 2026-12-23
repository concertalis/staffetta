// Package probe is the compile probe for the accepted Staffetta public API.
//
// It mirrors the signatures in docs/adr/0001-public-contract.md without the
// implementation. The package is not imported by the rest of the module.
package probe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strconv"
	"time"
	"uuid"
)

// ErrNoHandler reports that a command or query has no registered handler.
var ErrNoHandler = errors.New("staffetta: no handler")

// Transport and process errors.
var (
	ErrLeaseLost        = errors.New("staffetta: lease lost")
	ErrQueueFull        = errors.New("staffetta: queue full")
	ErrDuplicateMessage = errors.New("staffetta: duplicate message")
	ErrClosed           = errors.New("staffetta: transport closed")
	ErrInvalidEnvelope  = errors.New("staffetta: invalid envelope")
	ErrDecode           = errors.New("staffetta: decode failure")
	ErrUnknownMessage   = errors.New("staffetta: unknown message or version")
)

// Kind names a message kind.
type Kind string

// The three contract kinds staffetta handles synchronously.
const (
	KindCommand Kind = "command"
	KindQuery   Kind = "query"
	KindEvent   Kind = "event"
)

// Definition is the sealed interface both contract types implement.
type Definition interface {
	Name() string
	Version() int
	Kind() Kind
	MessageType() string
	ResultType() string
	Queue() string
	definition() (message, result reflect.Type)
}

// Contract is a typed command or query contract.
type Contract[M, R any] struct {
	name        string
	queue       string
	kind        Kind
	messageType string
	resultType  string
	version     int
}

// Command builds a command contract.
func Command[M, R any](name string, version int) Contract[M, R] {
	return Contract[M, R]{
		name:        name,
		version:     version,
		kind:        KindCommand,
		messageType: reflect.TypeFor[M]().String(),
		resultType:  reflect.TypeFor[R]().String(),
	}
}

// Query builds a query contract.
func Query[M, R any](name string, version int) Contract[M, R] {
	return Contract[M, R]{
		name:        name,
		version:     version,
		kind:        KindQuery,
		messageType: reflect.TypeFor[M]().String(),
		resultType:  reflect.TypeFor[R]().String(),
	}
}

// Name returns the stable wire name.
func (c Contract[M, R]) Name() string { return c.name }

// Version returns the schema version.
func (c Contract[M, R]) Version() int { return c.version }

// Kind returns command or query.
func (c Contract[M, R]) Kind() Kind { return c.kind }

// MessageType returns the Go type name of the message.
func (c Contract[M, R]) MessageType() string { return c.messageType }

// ResultType returns the Go type name of the result.
func (c Contract[M, R]) ResultType() string { return c.resultType }

// Queue returns the queue the contract is sent to, or empty.
func (c Contract[M, R]) Queue() string { return c.queue }

// OnQueue returns a copy of the contract with the queue set.
func (c Contract[M, R]) OnQueue(queue string) Contract[M, R] {
	c.queue = queue
	return c
}

func (Contract[M, R]) definition() (message, result reflect.Type) {
	return reflect.TypeFor[M](), reflect.TypeFor[R]()
}

// EventContract is a typed event contract.
type EventContract[M any] struct {
	queue       string
	name        string
	messageType string
	version     int
}

// Event builds an event contract.
func Event[M any](name string, version int) EventContract[M] {
	return EventContract[M]{
		name:        name,
		version:     version,
		messageType: reflect.TypeFor[M]().String(),
	}
}

// Name returns the stable wire name.
func (c EventContract[M]) Name() string { return c.name }

// Version returns the schema version.
func (c EventContract[M]) Version() int { return c.version }

// Kind returns event.
func (c EventContract[M]) Kind() Kind { return KindEvent }

// MessageType returns the Go type name of the event message.
func (c EventContract[M]) MessageType() string { return c.messageType }

// ResultType is empty for an event.
func (c EventContract[M]) ResultType() string { return "" }

// Queue returns the queue the event is sent to, or empty.
func (c EventContract[M]) Queue() string { return c.queue }

// OnQueue returns a copy of the event contract with the queue set.
func (c EventContract[M]) OnQueue(queue string) EventContract[M] {
	c.queue = queue
	return c
}

func (EventContract[M]) definition() (message, result reflect.Type) {
	return reflect.TypeFor[M](), nil
}

// Source is the optional origin of a message declaration.
type Source struct {
	File string
	Line int
}

// HandlerDescriptor describes one registered handler or subscriber.
type HandlerDescriptor struct {
	Symbol string
	Source Source
}

// PublisherDescriptor describes one declared publisher.
type PublisherDescriptor struct {
	Symbol string
	Source Source
}

// MessageDescriptor describes one declared command, query or event.
type MessageDescriptor struct {
	Name        string
	Queue       string
	Kind        Kind
	MessageType string
	ResultType  string
	Source      Source
	Handlers    []HandlerDescriptor
	Publishers  []PublisherDescriptor
	Version     int
}

// WorkerDescriptor describes one worker and the queues it reads.
type WorkerDescriptor struct {
	Name   string
	Queues []string
}

// Registration configures the registration that returned it.
type Registration struct {
	file   string
	symbol string
	line   int
}

// Origin records the file and line of the registration.
func (r *Registration) Origin(file string, line int) *Registration {
	r.file, r.line = file, line
	return r
}

// HandlerSymbol overrides the symbol derived from the registered function.
func (r *Registration) HandlerSymbol(symbol string) *Registration {
	r.symbol = symbol
	return r
}

type entry struct {
	definition   Definition
	registration *Registration
	publisher    bool
}

// Builder collects registrations and produces an immutable Bus.
type Builder struct {
	entries []entry
}

// NewBuilder returns an empty builder.
func NewBuilder() *Builder {
	return &Builder{}
}

// Register adds a handler for a command or query contract.
func (b *Builder) Register[M, R any](c Contract[M, R], _ func(context.Context, M) (R, error)) *Registration {
	registration := &Registration{}
	b.entries = append(b.entries, entry{definition: c, registration: registration})
	return registration
}

// Subscribe adds a subscriber for an event contract.
func (b *Builder) Subscribe[M any](c EventContract[M], _ func(context.Context, M) error) *Registration {
	registration := &Registration{}
	b.entries = append(b.entries, entry{definition: c, registration: registration})
	return registration
}

// Declare declares a message without a handler.
func (b *Builder) Declare(d Definition) *Registration {
	registration := &Registration{}
	b.entries = append(b.entries, entry{definition: d, registration: registration})
	return registration
}

// DeclarePublisher declares a message and the function that publishes it.
func (b *Builder) DeclarePublisher(d Definition, _ any) *Registration {
	registration := &Registration{}
	b.entries = append(b.entries, entry{definition: d, registration: registration, publisher: true})
	return registration
}

// Upcast registers a converter from one message version to the next.
func (b *Builder) Upcast[From, To any](name string, fromVersion int, fn func(From) (To, error)) {
	_ = name
	_ = fromVersion
	_ = fn
}

// Build returns an immutable bus.
func (b *Builder) Build() (*Bus, error) {
	descriptors := make([]MessageDescriptor, 0, len(b.entries))
	for _, item := range b.entries {
		descriptors = append(descriptors, MessageDescriptor{
			Name:        item.definition.Name(),
			Version:     item.definition.Version(),
			Kind:        item.definition.Kind(),
			MessageType: item.definition.MessageType(),
			ResultType:  item.definition.ResultType(),
		})
	}
	return &Bus{descriptors: descriptors}, nil
}

// Bus dispatches synchronous messages and publishes local events.
type Bus struct {
	descriptors []MessageDescriptor
}

// Dispatch calls the one registered handler directly.
func (b *Bus) Dispatch[M, R any](_ context.Context, _ Contract[M, R], _ M) (R, error) {
	var zero R
	return zero, nil
}

// Publish calls every subscriber in registration order.
func (b *Bus) Publish[M any](_ context.Context, _ EventContract[M], _ M) error {
	return nil
}

// Process decodes an envelope and runs its handler or subscribers.
func (b *Bus) Process(_ context.Context, _ Envelope, _ Codec) error {
	return nil
}

// Descriptors returns the message descriptors collected at build time.
func (b *Bus) Descriptors() []MessageDescriptor {
	return b.descriptors
}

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
func (e Envelope) Validate() error { return nil }

// String renders the envelope without payload or header values.
func (e Envelope) String() string {
	return "Envelope{id=" + e.ID.String() + ", name=" + e.Name + ", version=" + strconv.Itoa(e.Version) + "}"
}

// GoString renders the envelope for %#v without payload or header values.
func (e Envelope) GoString() string { return e.String() }

// Format writes the redacted form for every verb.
func (e Envelope) Format(state fmt.State, _ rune) {
	_, _ = io.WriteString(state, e.String())
}

// LogValue renders the envelope for slog without payload or header values.
func (e Envelope) LogValue() slog.Value { return slog.StringValue(e.String()) }

// Codec encodes and decodes message payloads.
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

// JSONCodec is the default encoding/json/v2 codec.
type JSONCodec struct {
	limits Limits
}

// NewJSONCodec returns a JSON codec with the given limits.
func NewJSONCodec(limits Limits) *JSONCodec { return &JSONCodec{limits: limits} }

// ContentType returns the JSON content type.
func (c *JSONCodec) ContentType() string { return "application/json" }

// Encode renders a value as JSON.
func (c *JSONCodec) Encode(_ any) ([]byte, error) { return []byte("{}"), nil }

// Decode fills value from JSON.
func (c *JSONCodec) Decode(_ []byte, _ any) error { return nil }

// IDSource produces a fresh envelope ID.
type IDSource func() uuid.UUID

// Clock returns the creation time of an envelope.
type Clock func() time.Time

// EnvelopeOptions configures envelope creation and decoding.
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
	codec := options.Codec
	if codec == nil {
		codec = NewJSONCodec(options.Limits)
	}
	payload, err := codec.Encode(message)
	if err != nil {
		return Envelope{}, err
	}
	newID := options.NewID
	if newID == nil {
		newID = uuid.New
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	id := newID()
	return Envelope{
		ID:            id,
		Name:          c.Name(),
		Version:       c.Version(),
		CorrelationID: id,
		CreatedAt:     now().UTC(),
		ContentType:   codec.ContentType(),
		Payload:       payload,
	}, nil
}

// NewEventEnvelope encodes an event message into an envelope.
func NewEventEnvelope[M any](c EventContract[M], message M, options EnvelopeOptions) (Envelope, error) {
	codec := options.Codec
	if codec == nil {
		codec = NewJSONCodec(options.Limits)
	}
	payload, err := codec.Encode(message)
	if err != nil {
		return Envelope{}, err
	}
	newID := options.NewID
	if newID == nil {
		newID = uuid.New
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	id := newID()
	return Envelope{
		ID:            id,
		Name:          c.Name(),
		Version:       c.Version(),
		CorrelationID: id,
		CreatedAt:     now().UTC(),
		ContentType:   codec.ContentType(),
		Payload:       payload,
	}, nil
}

// Decode checks the envelope against a contract and fills the message.
func Decode[M, R any](e Envelope, c Contract[M, R], codec Codec) (M, error) {
	var message M
	if codec == nil {
		codec = NewJSONCodec(DefaultLimits())
	}
	if err := codec.Decode(e.Payload, &message); err != nil {
		return message, err
	}
	return message, nil
}

// Receipt reports that a transport accepted a message.
type Receipt struct {
	ID uuid.UUID
}

// SendOptions configures one send.
type SendOptions struct {
	Headers      map[string]string
	TraceContext map[string]string
	Delay        time.Duration
}

// MessageInfo is the routed identity of the message a handler is running.
type MessageInfo struct {
	Name          string
	Version       int
	Attempt       int
	ID            uuid.UUID
	CorrelationID uuid.UUID
	CausationID   uuid.UUID
}

// MessageInfoFrom returns the message identity stored in a handler context.
func MessageInfoFrom(ctx context.Context) (MessageInfo, bool) {
	_ = ctx
	return MessageInfo{}, false
}

// Sender sends messages to a publisher.
type Sender struct{}

// Publisher is the part of a Transport that a Sender needs.
type Publisher interface {
	Publish(ctx context.Context, queue string, e Envelope, delay time.Duration) error
	Capabilities() Capabilities
}

// NewSender returns a sender over a publisher.
func NewSender(_ Publisher, _ EnvelopeOptions) (*Sender, error) {
	return &Sender{}, nil
}

// Send encodes and sends a command to its queue.
func (s *Sender) Send[M, R any](_ context.Context, _ Contract[M, R], _ M, _ SendOptions) (Receipt, error) {
	return Receipt{ID: uuid.New()}, nil
}

// SendEvent encodes and sends an event to its queue.
func (s *Sender) SendEvent[M any](_ context.Context, _ EventContract[M], _ M, _ SendOptions) (Receipt, error) {
	return Receipt{ID: uuid.New()}, nil
}

// Reason is a fixed dead-letter reason.
type Reason string

// Fixed dead-letter reasons.
const (
	ReasonAttempts        Reason = "attempts"
	ReasonPermanent       Reason = "permanent"
	ReasonInvalidEnvelope Reason = "invalid_envelope"
	ReasonDecode          Reason = "decode"
)

// Lease is one delivery's claim on a message.
type Lease struct {
	Token string
}

// Delivery is one received message and its lease.
type Delivery struct {
	Lease    Lease
	Queue    string
	Envelope Envelope
}

// Capabilities describes what a transport supports.
type Capabilities struct {
	Durable         bool
	LeaseExtension  bool
	DelayedDelivery bool
	MaxPayloadBytes int
}

// Transport is the non-generic queue interface.
type Transport interface {
	Publish(ctx context.Context, queue string, e Envelope, delay time.Duration) error
	Receive(ctx context.Context, queue string, lease time.Duration) (Delivery, error)
	Extend(ctx context.Context, l Lease, d time.Duration) (time.Time, error)
	Ack(ctx context.Context, l Lease) error
	Retry(ctx context.Context, l Lease, delay time.Duration) error
	DeadLetter(ctx context.Context, l Lease, reason Reason) error
	Capabilities() Capabilities
	Close() error
}

// Permanent marks an error as a permanent failure that must not be retried.
func Permanent(err error) error { return err }

// IsPermanent reports whether an error was marked permanent.
func IsPermanent(err error) bool { return false }

// DecodeEvent checks the envelope against an event contract and fills the message.
func DecodeEvent[M any](e Envelope, c EventContract[M], codec Codec) (M, error) {
	var message M
	if codec == nil {
		codec = NewJSONCodec(DefaultLimits())
	}
	if err := codec.Decode(e.Payload, &message); err != nil {
		return message, err
	}
	return message, nil
}
