package staffetta

import (
	"context"
	"errors"
	"fmt"

	"github.com/concertalis/staffetta/internal/failure"
)

// Process failures. They are distinguishable with errors.Is.
var (
	// ErrInvalidEnvelope reports a structurally invalid envelope or one whose
	// content type does not match the codec.
	ErrInvalidEnvelope = errors.New("staffetta: invalid envelope")
	// ErrDecode reports a payload or upcast conversion that does not decode.
	ErrDecode = errors.New("staffetta: decode failure")
	// ErrUnknownMessage reports a message name or version the bus does not know.
	ErrUnknownMessage = errors.New("staffetta: unknown message or version")
)

type processGroup struct {
	info     messageInfo
	decode   func([]byte, Codec) (any, error)
	upcasts  map[int]func([]byte, Codec) (any, error)
	handlers []func(context.Context, any) error
}

func decodeMessage[M any](payload []byte, codec Codec) (any, error) {
	var message M
	if err := codec.Decode(payload, &message); err != nil {
		return nil, fmt.Errorf("%w: payload does not match the message type", ErrDecode)
	}
	return message, nil
}

func typedMessage[M any](message any) (M, bool) {
	if message == nil {
		var zero M
		// Only an interface zero value loses its type when boxed in any.
		return zero, any(zero) == nil
	}
	typed, ok := message.(M)
	return typed, ok
}

// Process validates and decodes an envelope and runs its one handler or every
// subscriber. A command's result is discarded. An event is one message: if one
// subscriber fails or panics the others still run, and a retry runs all of them
// again. A panic is not recovered: it reaches the caller after the others ran.
// The handler context carries MessageInfo built from the envelope.
func (b *Bus) Process(ctx context.Context, envelope Envelope, codec Codec) error {
	if ctx == nil {
		return failure.BeforeHandler(errors.New("staffetta: nil context"))
	}
	if codec == nil {
		codec = NewJSONCodec(DefaultLimits())
	}
	if err := envelope.Validate(); err != nil {
		return failure.BeforeHandler(fmt.Errorf("%w: %w", ErrInvalidEnvelope, err))
	}
	if b == nil || b.process == nil {
		return failure.BeforeHandler(fmt.Errorf("%w: %s v%d", ErrUnknownMessage, envelope.Name, envelope.Version))
	}
	group := b.process[envelope.Name]
	if group == nil || envelope.Version > group.info.Version {
		return failure.BeforeHandler(fmt.Errorf("%w: %s v%d", ErrUnknownMessage, envelope.Name, envelope.Version))
	}
	if envelope.ContentType != codec.ContentType() {
		return failure.BeforeHandler(fmt.Errorf("%w: content type does not match codec", ErrInvalidEnvelope))
	}
	decode := group.decode
	if envelope.Version != group.info.Version {
		decode = group.upcasts[envelope.Version]
		if decode == nil {
			return failure.BeforeHandler(fmt.Errorf("%w: %s v%d", ErrUnknownMessage, envelope.Name, envelope.Version))
		}
	}
	if len(group.handlers) == 0 {
		return failure.BeforeHandler(fmt.Errorf("%w: %s v%d", ErrNoHandler, envelope.Name, envelope.Version))
	}
	value, err := decode(envelope.Payload, codec)
	if err != nil {
		return failure.BeforeHandler(err)
	}
	if err := ctx.Err(); err != nil {
		return failure.BeforeHandler(err)
	}
	info := MessageInfo{
		ID:            envelope.ID,
		CorrelationID: envelope.CorrelationID,
		CausationID:   envelope.CausationID,
		Name:          envelope.Name,
		Version:       envelope.Version,
		Attempt:       envelope.Attempt,
	}
	ctx = withMessageInfo(ctx, info)
	if group.info.Kind == KindEvent {
		if failures := runSubscribers(ctx, group.handlers, value); len(failures) > 0 {
			return failure.AfterHandler(&subscriberErrors{failures: failures})
		}
		return nil
	}
	return failure.AfterHandler(group.handlers[0](ctx, value))
}

// runSubscribers runs every subscriber and collects the failures. A panic or
// runtime.Goexit in one of them still lets the others run, and then goes on to
// the caller.
func runSubscribers(ctx context.Context, subscribers []func(context.Context, any) error, value any) []error {
	var failures []error
	for index, invoke := range subscribers {
		if err := ctx.Err(); err != nil {
			if !errors.Is(errors.Join(failures...), err) {
				failures = append(failures, err)
			}
			break
		}
		if err := runSubscriber(ctx, invoke, value, subscribers[index+1:]); err != nil {
			failures = append(failures, err)
		}
	}
	return failures
}

func runSubscriber(ctx context.Context, invoke func(context.Context, any) error, value any, rest []func(context.Context, any) error) error {
	returned := false
	defer func() {
		if !returned {
			// The panic is what the caller sees, so these errors are dropped.
			_ = runSubscribers(ctx, rest, value)
		}
	}()
	err := invoke(ctx, value)
	returned = true
	return err
}

// subscriberErrors holds the failures of one event. IsPermanent needs to tell
// it from other joined errors.
type subscriberErrors struct {
	failures []error
}

func (e *subscriberErrors) Error() string { return errors.Join(e.failures...).Error() }

func (e *subscriberErrors) Unwrap() []error { return e.failures }
