package staffetta

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

type processTypedError struct {
	code int
}

func (e *processTypedError) Error() string {
	return fmt.Sprintf("process handler failed with code %d", e.code)
}

func TestProcessHandlerErrorKeepsTypeTextAndSentinel(t *testing.T) {
	t.Parallel()

	command := Command[user, commandResult]("users.create", 1)
	envelope, err := NewEnvelope(command, user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	builder := NewBuilder()
	wantText := "wrapped context: process handler failed with code 9: staffetta: decode failure"
	builder.Register(command, func(context.Context, user) (commandResult, error) {
		return commandResult{}, fmt.Errorf("wrapped context: %w: %w", &processTypedError{code: 9}, ErrDecode)
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	processErr := bus.Process(t.Context(), envelope, nil)
	if processErr == nil {
		t.Fatal("Process returned nil")
	}
	if processErr.Error() != wantText {
		t.Errorf("Process error text = %q, want %q", processErr.Error(), wantText)
	}
	if !errors.Is(processErr, ErrDecode) {
		t.Errorf("Process error = %v, want ErrDecode reachable", processErr)
	}
	var typed *processTypedError
	if !errors.As(processErr, &typed) || typed.code != 9 {
		t.Errorf("errors.As = %v, want processTypedError with code 9", processErr)
	}
}
