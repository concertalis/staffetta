// Package failure carries whether a Bus.Process failure happened before or
// after a handler ran. It exists only so the worker can classify a delivery
// without adding a public name to the root package.
package failure

import "errors"

// Phase says when a Process failure happened.
type Phase uint8

const (
	// Before means the failure happened before any handler or subscriber ran.
	Before Phase = iota + 1
	// After means a handler or subscriber returned the failure.
	After
)

// Tagged is a Process error with its phase. Its text is the wrapped error's
// text, and errors.Is and errors.As walk through it to the wrapped error.
type Tagged struct {
	Err   error
	Phase Phase
}

// Error returns the wrapped error's text.
func (t *Tagged) Error() string { return t.Err.Error() }

// Unwrap returns the wrapped error.
func (t *Tagged) Unwrap() error { return t.Err }

// BeforeHandler marks err as happening before any handler or subscriber ran.
func BeforeHandler(err error) error {
	if err == nil {
		return nil
	}
	return &Tagged{Phase: Before, Err: err}
}

// AfterHandler marks err as returned by a handler or subscriber.
func AfterHandler(err error) error {
	if err == nil {
		return nil
	}
	return &Tagged{Phase: After, Err: err}
}

// IsBefore reports whether the outermost Process phase tag says the failure
// happened before a handler ran. An untagged error is not a before-handler
// failure.
func IsBefore(err error) bool {
	var tagged *Tagged
	if !errors.As(err, &tagged) {
		return false
	}
	return tagged.Phase == Before
}
