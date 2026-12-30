package staffetta

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

type userV1 struct {
	Name string
}

type userV2 struct {
	FirstName string
	LastName  string
}

type userV3 struct {
	FullName string
}

type userOther struct {
	Value string
}

func upcastV1toV2(in userV1) (userV2, error) {
	return userV2{FirstName: in.Name}, nil
}

func upcastV2toV3(in userV2) (userV3, error) {
	return userV3{FullName: strings.TrimSpace(in.FirstName + " " + in.LastName)}, nil
}

func TestUpcastConvertsChainToHandler(t *testing.T) {
	t.Parallel()

	command := Command[userV3, commandResult]("users.create", 3)
	builder := NewBuilder()
	builder.Upcast("users.create", 1, upcastV1toV2)
	builder.Upcast("users.create", 2, upcastV2toV3)
	var got userV3
	var info MessageInfo
	var hasInfo bool
	builder.Register(command, func(ctx context.Context, input userV3) (commandResult, error) {
		got = input
		info, hasInfo = MessageInfoFrom(ctx)
		return commandResult{OK: true}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	first, err := NewEnvelope(Command[userV1, commandResult]("users.create", 1), userV1{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope v1: %v", err)
	}
	if processErr := bus.Process(t.Context(), first, nil); processErr != nil {
		t.Fatalf("Process v1: %v", processErr)
	}
	if got.FullName != "Alice" {
		t.Errorf("v1 converted message = %+v", got)
	}
	if !hasInfo || info.ID != first.ID || info.Name != first.Name || info.Version != 1 {
		t.Errorf("v1 MessageInfo = %+v, want the incoming %s v1 envelope %s", info, first.Name, first.ID)
	}

	second, err := NewEnvelope(Command[userV2, commandResult]("users.create", 2), userV2{FirstName: "Bob", LastName: "Brown"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope v2: %v", err)
	}
	if processErr := bus.Process(t.Context(), second, nil); processErr != nil {
		t.Fatalf("Process v2: %v", processErr)
	}
	if got.FullName != "Bob Brown" {
		t.Errorf("v2 converted message = %+v", got)
	}

	third, err := NewEnvelope(command, userV3{FullName: "Carol"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope v3: %v", err)
	}
	if processErr := bus.Process(t.Context(), third, nil); processErr != nil {
		t.Fatalf("Process v3: %v", processErr)
	}
	if got.FullName != "Carol" {
		t.Errorf("v3 direct message = %+v", got)
	}
}

func TestUpcastEventRunsEverySubscriber(t *testing.T) {
	t.Parallel()

	event := Event[userV2]("users.changed", 2)
	builder := NewBuilder()
	builder.Upcast("users.changed", 1, upcastV1toV2)
	calls := 0
	builder.Subscribe(event, func(_ context.Context, input userV2) error {
		calls++
		if input.FirstName != "Alice" {
			t.Errorf("subscriber input = %+v", input)
		}
		return nil
	})
	builder.Subscribe(event, func(_ context.Context, input userV2) error {
		calls++
		if input.FirstName != "Alice" {
			t.Errorf("second subscriber input = %+v", input)
		}
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEventEnvelope(Event[userV1]("users.changed", 1), userV1{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEventEnvelope: %v", err)
	}
	if processErr := bus.Process(t.Context(), envelope, nil); processErr != nil {
		t.Fatalf("Process: %v", processErr)
	}
	if calls != 2 {
		t.Errorf("subscriber calls = %d, want 2", calls)
	}
}

func TestUpcastDeliversNilInterfaceMessage(t *testing.T) {
	t.Parallel()

	const name = "users.create"
	builder := NewBuilder()
	builder.Upcast(name, 1, func(input any) (fmt.Stringer, error) {
		if input != nil {
			t.Errorf("v1 input = %v, want nil", input)
		}
		var converted fmt.Stringer
		return converted, nil
	})
	builder.Upcast(name, 2, func(input fmt.Stringer) (fmt.Stringer, error) {
		if input != nil {
			t.Errorf("v2 input = %v, want nil", input)
		}
		return input, nil
	})
	called := false
	builder.Register(Command[fmt.Stringer, commandResult](name, 3), func(_ context.Context, input fmt.Stringer) (commandResult, error) {
		called = true
		if input != nil {
			t.Errorf("handler input = %v, want nil", input)
		}
		return commandResult{}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEnvelope(Command[any, commandResult](name, 1), nil, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	if err := bus.Process(t.Context(), envelope, nil); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if !called {
		t.Error("handler did not run")
	}
}

func TestBuildValidatesUpcastChain(t *testing.T) {
	t.Parallel()

	cases := []struct {
		build func(*Builder)
		name  string
	}{
		{
			name: "unknown message",
			build: func(b *Builder) {
				b.Upcast("users.missing", 1, upcastV1toV2)
			},
		},
		{
			name: "nil function",
			build: func(b *Builder) {
				b.Register(Command[userV2, commandResult]("users.create", 2), func(context.Context, userV2) (commandResult, error) {
					return commandResult{}, nil
				})
				b.Upcast[userV1, userV2]("users.create", 1, nil)
			},
		},
		{
			name: "zero from version",
			build: func(b *Builder) {
				b.Register(Command[userV2, commandResult]("users.create", 2), func(context.Context, userV2) (commandResult, error) {
					return commandResult{}, nil
				})
				b.Upcast("users.create", 0, upcastV1toV2)
			},
		},
		{
			name: "duplicate step",
			build: func(b *Builder) {
				b.Register(Command[userV3, commandResult]("users.create", 3), func(context.Context, userV3) (commandResult, error) {
					return commandResult{}, nil
				})
				b.Upcast("users.create", 1, upcastV1toV2)
				b.Upcast("users.create", 1, upcastV1toV2)
				b.Upcast("users.create", 2, upcastV2toV3)
			},
		},
		{
			name: "gap before registered",
			build: func(b *Builder) {
				b.Register(Command[userV3, commandResult]("users.create", 3), func(context.Context, userV3) (commandResult, error) {
					return commandResult{}, nil
				})
				b.Upcast("users.create", 1, upcastV1toV2)
			},
		},
		{
			name: "gap in chain",
			build: func(b *Builder) {
				b.Register(Command[userV3, commandResult]("users.create", 4), func(context.Context, userV3) (commandResult, error) {
					return commandResult{}, nil
				})
				b.Upcast("users.create", 1, upcastV1toV2)
				b.Upcast("users.create", 3, upcastV2toV3)
			},
		},
		{
			name: "neighbour types differ",
			build: func(b *Builder) {
				b.Register(Command[userV3, commandResult]("users.create", 3), func(context.Context, userV3) (commandResult, error) {
					return commandResult{}, nil
				})
				b.Upcast("users.create", 1, upcastV1toV2)
				b.Upcast("users.create", 2, func(userOther) (userV3, error) {
					return userV3{}, nil
				})
			},
		},
		{
			name: "last type differs from message",
			build: func(b *Builder) {
				b.Register(Command[userV3, commandResult]("users.create", 2), func(context.Context, userV3) (commandResult, error) {
					return commandResult{}, nil
				})
				b.Upcast("users.create", 1, func(userV1) (userV2, error) {
					return userV2{}, nil
				})
			},
		},
		{
			name: "converter targets newer version",
			build: func(b *Builder) {
				b.Register(Command[userV2, commandResult]("users.create", 2), func(context.Context, userV2) (commandResult, error) {
					return commandResult{}, nil
				})
				b.Upcast("users.create", 1, upcastV1toV2)
				b.Upcast("users.create", 2, func(userV2) (userV2, error) {
					return userV2{}, nil
				})
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			builder := NewBuilder()
			testCase.build(builder)
			if _, err := builder.Build(); err == nil || !strings.Contains(strings.ToLower(err.Error()), "upcast") && !strings.Contains(strings.ToLower(err.Error()), "converter") {
				t.Errorf("Build error = %v, want an upcast or converter problem", err)
			}
		})
	}
}

func TestProcessOldVersionWithoutChainIsUnknown(t *testing.T) {
	t.Parallel()

	command := Command[userV3, commandResult]("users.create", 3)
	builder := NewBuilder()
	builder.Register(command, func(_ context.Context, input userV3) (commandResult, error) {
		t.Errorf("handler called with %+v", input)
		return commandResult{}, nil
	})
	builder.Upcast("users.create", 2, upcastV2toV3)
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	old, err := NewEnvelope(Command[userV1, commandResult]("users.create", 1), userV1{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope old: %v", err)
	}
	if processErr := bus.Process(t.Context(), old, nil); !errors.Is(processErr, ErrUnknownMessage) {
		t.Errorf("Process v1 without chain = %v, want ErrUnknownMessage", processErr)
	}
	newer, err := NewEnvelope(Command[userV3, commandResult]("users.create", 4), userV3{FullName: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope newer: %v", err)
	}
	if processErr := bus.Process(t.Context(), newer, nil); !errors.Is(processErr, ErrUnknownMessage) {
		t.Errorf("Process newer version = %v, want ErrUnknownMessage", processErr)
	}
}

func TestUpcastConverterErrorIsHiddenDecodeFailure(t *testing.T) {
	t.Parallel()

	const marker = "CONVERTER-SECRET-MARKER"
	command := Command[userV2, commandResult]("users.create", 2)
	builder := NewBuilder()
	builder.Register(command, func(context.Context, userV2) (commandResult, error) {
		t.Error("handler ran after a converter error")
		return commandResult{}, nil
	})
	builder.Upcast("users.create", 1, func(userV1) (userV2, error) {
		return userV2{}, errors.New(marker)
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEnvelope(Command[userV1, commandResult]("users.create", 1), userV1{Name: marker}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	processErr := bus.Process(t.Context(), envelope, nil)
	if !errors.Is(processErr, ErrDecode) {
		t.Errorf("Process converter error = %v, want ErrDecode", processErr)
	}
	if processErr == nil || strings.Contains(processErr.Error(), marker) {
		t.Errorf("Process converter error leaks marker: %v", processErr)
	}
}
