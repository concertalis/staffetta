package staffetta

import (
	"context"
	"errors"
	"fmt"
)

// ErrNoHandler reports that a command or query has no registered handler.
var ErrNoHandler = errors.New("staffetta: no handler")

// Dispatch calls the one registered handler directly and returns its typed
// result. A missing handler is ErrNoHandler; a contract that conflicts with
// the registered contract is an error, never a panic. A cancelled context
// returns its error and calls nothing.
func (b *Bus) Dispatch[M, R any](ctx context.Context, c Contract[M, R], message M) (R, error) {
	var zero R
	if ctx == nil {
		return zero, errors.New("staffetta: nil context")
	}
	if b == nil {
		return zero, fmt.Errorf("%w: %s", ErrNoHandler, c.Name())
	}
	want := describe(c)
	if err := b.checkContract(want); err != nil {
		return zero, err
	}
	for _, entry := range b.entries {
		if entry.role != roleRegister || entry.info.Name != want.Name {
			continue
		}
		handler, ok := entry.handler.(func(context.Context, M) (R, error))
		if !ok {
			return zero, fmt.Errorf("staffetta: handler for %q has another type", want.Name)
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return handler(ctx, message)
	}
	return zero, fmt.Errorf("%w: %s", ErrNoHandler, want.Name)
}

// Publish calls every subscriber in registration order in the caller's
// goroutine. It is local and stores nothing. One failure does not stop the
// others and the joined error is permanent only if every failure is
// permanent. Cancellation stops before the next subscriber and includes the
// context error. Cancellation after the last subscriber is not an error.
func (b *Bus) Publish[M any](ctx context.Context, c EventContract[M], message M) error {
	if ctx == nil {
		return errors.New("staffetta: nil context")
	}
	want := describe(c)
	if b != nil {
		if err := b.checkContract(want); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b == nil {
		return nil
	}
	var joined []error
	for _, entry := range b.entries {
		if entry.role != roleSubscribe || entry.info.Name != want.Name {
			continue
		}
		if err := ctx.Err(); err != nil {
			if !errors.Is(errors.Join(joined...), err) {
				joined = append(joined, err)
			}
			break
		}
		subscriber, ok := entry.handler.(func(context.Context, M) error)
		if !ok {
			joined = append(joined, fmt.Errorf("staffetta: subscriber for %q has another type", want.Name))
			continue
		}
		if err := subscriber(ctx, message); err != nil {
			joined = append(joined, err)
		}
	}
	if len(joined) > 0 {
		return &subscriberErrors{failures: joined}
	}
	return nil
}

func (b *Bus) checkContract(want messageInfo) error {
	matched := false
	for _, entry := range b.entries {
		if entry.info.Name != want.Name {
			continue
		}
		if entry.info.Queue != want.Queue {
			return fmt.Errorf("staffetta: contract %q has queue %q but was registered with queue %q; use the same OnQueue contract", want.Name, want.Queue, entry.info.Queue)
		}
		if entry.info != want {
			return fmt.Errorf("staffetta: contract %q does not match the registered version, kind or types", want.Name)
		}
		matched = true
	}
	if !matched && want.Kind == KindEvent && !validWireName(want.Name) {
		return fmt.Errorf("staffetta: invalid event contract name %q", want.Name)
	}
	return nil
}
