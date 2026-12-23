package staffetta

import "slices"

type permanentError struct {
	err error
}

func (e permanentError) Error() string { return "staffetta: permanent failure" }

func (e permanentError) Unwrap() error { return e.err }

// Permanent marks an error as a handler failure that must not be retried.
// The marked error keeps its cause for errors.Is and errors.As; its text is
// not copied into the permanent error's message.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err: err}
}

// IsPermanent reports whether err was marked with Permanent. The error of an
// event is permanent only when every failed subscriber's error is, because a
// retry can still help the others.
func IsPermanent(err error) bool {
	//nolint:errorlint // This walks the error tree itself.
	switch typed := err.(type) {
	case permanentError:
		return true
	case *subscriberErrors:
		return !slices.ContainsFunc(typed.failures, func(failure error) bool { return !IsPermanent(failure) })
	case interface{ Unwrap() error }:
		return IsPermanent(typed.Unwrap())
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(typed.Unwrap(), IsPermanent)
	default:
		return false
	}
}
