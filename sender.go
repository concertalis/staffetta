package staffetta

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"
	"uuid"
)

// Receipt reports that a transport accepted a message. It carries only the
// envelope ID and says nothing about a handler running.
type Receipt struct {
	ID uuid.UUID
}

// SendOptions configures one send. Delay must not be negative.
type SendOptions struct {
	Headers      map[string]string
	TraceContext map[string]string
	Delay        time.Duration
}

// MessageInfo is the routed identity of the message a handler is running. It
// never carries the payload or headers.
type MessageInfo struct {
	Name          string
	Version       int
	Attempt       int
	ID            uuid.UUID
	CorrelationID uuid.UUID
	CausationID   uuid.UUID
}

type messageInfoKey struct{}

// withMessageInfo stores info in ctx for MessageInfoFrom and Sender.
func withMessageInfo(ctx context.Context, info MessageInfo) context.Context {
	return context.WithValue(ctx, messageInfoKey{}, info)
}

// MessageInfoFrom returns the message identity stored in a handler context.
func MessageInfoFrom(ctx context.Context) (MessageInfo, bool) {
	if ctx == nil {
		return MessageInfo{}, false
	}
	info, ok := ctx.Value(messageInfoKey{}).(MessageInfo)
	return info, ok
}

// Sender encodes messages and hands them to a publisher.
type Sender struct {
	transport    Publisher
	options      EnvelopeOptions
	capabilities Capabilities
}

// NewSender returns a sender over a publisher. Every Transport is a Publisher.
// A nil publisher is refused.
func NewSender(t Publisher, options EnvelopeOptions) (*Sender, error) {
	if t == nil {
		return nil, errors.New("staffetta: nil transport")
	}
	return &Sender{transport: t, options: options, capabilities: t.Capabilities()}, nil
}

// Send encodes a command or query into an envelope and sends it to the
// contract's queue. A query is refused because its caller needs the result.
func (s *Sender) Send[M, R any](ctx context.Context, c Contract[M, R], message M, options SendOptions) (Receipt, error) {
	if c.Kind() == KindQuery {
		return Receipt{}, errors.New("staffetta: a query cannot have a queue")
	}
	return s.send(ctx, c.Name(), c.Version(), c.Queue(), options, func() (Envelope, error) {
		return NewEnvelope(c, message, s.options)
	})
}

// SendEvent encodes an event into an envelope and sends it to the contract's
// queue.
func (s *Sender) SendEvent[M any](ctx context.Context, c EventContract[M], message M, options SendOptions) (Receipt, error) {
	return s.send(ctx, c.Name(), c.Version(), c.Queue(), options, func() (Envelope, error) {
		return NewEventEnvelope(c, message, s.options)
	})
}

func (s *Sender) send(ctx context.Context, name string, version int, queue string, options SendOptions, build func() (Envelope, error)) (Receipt, error) {
	if ctx == nil {
		return Receipt{}, errors.New("staffetta: nil context")
	}
	if s == nil || s.transport == nil {
		return Receipt{}, errors.New("staffetta: nil sender or transport")
	}
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	if queue == "" {
		return Receipt{}, fmt.Errorf("staffetta: contract %s has no queue; use OnQueue", name)
	}
	if !validWireName(queue) {
		return Receipt{}, fmt.Errorf("staffetta: contract %s has an invalid queue", name)
	}
	if options.Delay < 0 {
		return Receipt{}, errors.New("staffetta: delay must not be negative")
	}
	if options.Delay > 0 && !s.capabilities.DelayedDelivery {
		return Receipt{}, errors.New("staffetta: transport cannot delay messages")
	}
	envelope, err := build()
	if err != nil {
		return Receipt{}, err
	}
	if info, ok := MessageInfoFrom(ctx); ok {
		envelope.CausationID = info.ID
		envelope.CorrelationID = info.CorrelationID
		if info.CorrelationID == uuid.Nil() {
			envelope.CorrelationID = info.ID
		}
	}
	if len(options.Headers) > 0 {
		envelope.Headers = maps.Clone(options.Headers)
	}
	if len(options.TraceContext) > 0 {
		envelope.TraceContext = maps.Clone(options.TraceContext)
	}
	if err := envelope.Validate(); err != nil {
		return Receipt{}, err
	}
	if limit := s.capabilities.MaxPayloadBytes; limit > 0 && len(envelope.Payload) > limit {
		return Receipt{}, fmt.Errorf("staffetta: payload is %d bytes; transport limit is %d bytes", len(envelope.Payload), limit)
	}
	if err := s.transport.Publish(ctx, queue, envelope, options.Delay); err != nil {
		return Receipt{}, err
	}
	return Receipt{ID: envelope.ID}, nil
}
