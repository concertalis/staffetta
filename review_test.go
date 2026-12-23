package staffetta

import (
	"context"
	"errors"
	"fmt"
	htmltemplate "html/template"
	"strings"
	"testing"
	texttemplate "text/template"
)

type emptyOne struct{}

type emptyTwo struct{}

func ignoreEvent[M any](context.Context, M) error { return nil }

// TestBuildComparesGoTypes checks that types which share a graph name are still
// different message types.
func TestBuildComparesGoTypes(t *testing.T) {
	t.Parallel()

	tests := map[string]func(*Builder){
		"value and slice": func(b *Builder) {
			b.Declare(Event[user]("users.changed", 1))
			b.Subscribe(Event[[]user]("users.changed", 1), ignoreEvent[[]user])
		},
		"value and pointer": func(b *Builder) {
			b.Declare(Event[user]("users.changed", 1))
			b.Subscribe(Event[*user]("users.changed", 1), ignoreEvent[*user])
		},
		"same name in two packages": func(b *Builder) {
			b.Declare(Event[htmltemplate.Template]("users.changed", 1))
			b.Subscribe(Event[texttemplate.Template]("users.changed", 1), ignoreEvent[texttemplate.Template])
		},
		"two empty structs": func(b *Builder) {
			b.Declare(Event[emptyOne]("users.changed", 1))
			b.Subscribe(Event[emptyTwo]("users.changed", 1), ignoreEvent[emptyTwo])
		},
		"result type": func(b *Builder) {
			b.Declare(Query[user, user]("users.changed", 1))
			b.Declare(Query[user, []user]("users.changed", 1))
		},
	}
	for name, register := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			builder := NewBuilder()
			register(builder)
			if _, err := builder.Build(); err == nil || !strings.Contains(err.Error(), "conflicts with another declaration") {
				t.Errorf("Build error = %v, want a conflict", err)
			}
		})
	}
}

func TestDispatchComparesGoTypes(t *testing.T) {
	t.Parallel()

	builder := NewBuilder()
	builder.Declare(Command[user, user]("users.create", 1))
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	_, err = bus.Dispatch(t.Context(), Command[[]user, user]("users.create", 1), nil)
	if err == nil || errors.Is(err, ErrNoHandler) {
		t.Errorf("Dispatch error = %v, want a contract mismatch", err)
	}
}

func TestDispatchWithCancelledContextCallsNothing(t *testing.T) {
	t.Parallel()

	called := false
	command := Command[user, user]("users.create", 1)
	builder := NewBuilder()
	builder.Register(command, func(context.Context, user) (user, error) {
		called = true
		return user{}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := bus.Dispatch(ctx, command, user{}); !errors.Is(err, context.Canceled) {
		t.Errorf("Dispatch error = %v, want context.Canceled", err)
	}
	if called {
		t.Error("Dispatch called the handler with a cancelled context")
	}
}

func TestPublishCancelledAfterLastSubscriberSucceeds(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	event := Event[user]("users.changed", 1)
	builder := NewBuilder()
	builder.Subscribe(event, func(context.Context, user) error {
		cancel()
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if err := bus.Publish(ctx, event, user{}); err != nil {
		t.Errorf("Publish error = %v, want nil after every subscriber ran", err)
	}
}

func TestPublishReportsCancellationOnce(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	event := Event[user]("users.changed", 1)
	builder := NewBuilder()
	builder.Subscribe(event, func(ctx context.Context, _ user) error {
		cancel()
		return ctx.Err()
	})
	builder.Subscribe(event, func(context.Context, user) error {
		t.Error("the second subscriber ran after cancellation")
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	err = bus.Publish(ctx, event, user{})
	if err == nil || strings.Count(err.Error(), context.Canceled.Error()) != 1 {
		t.Errorf("Publish error = %q, want one cancellation", err)
	}
}

func TestBuildRefusesPaddedSymbols(t *testing.T) {
	t.Parallel()

	event := Event[user]("users.changed", 1)
	for _, symbol := range []string{" ", " app.Handle", "app.Handle "} {
		builder := NewBuilder()
		builder.Subscribe(event, ignoreEvent[user]).HandlerSymbol(symbol)
		builder.DeclarePublisher(event, ignoreEvent[user]).HandlerSymbol(symbol)
		_, err := builder.Build()
		if err == nil || strings.Count(err.Error(), "surrounding whitespace") != 2 {
			t.Errorf("Build with symbol %q = %v, want both registrations refused", symbol, err)
		}
	}
	builder := NewBuilder()
	builder.Subscribe(event, ignoreEvent[user]).HandlerSymbol("")
	if _, err := builder.Build(); err != nil {
		t.Errorf("Build with an explicit empty handler symbol: %v", err)
	}
}

type oversizedCodec struct{}

func (oversizedCodec) ContentType() string        { return "application/x-test" }
func (oversizedCodec) Encode(any) ([]byte, error) { return make([]byte, 11), nil }
func (oversizedCodec) Decode([]byte, any) error   { return nil }

func TestEnvelopeSizeLimitAppliesToCustomCodec(t *testing.T) {
	t.Parallel()

	command := Command[user, user]("users.create", 1)
	options := EnvelopeOptions{Codec: oversizedCodec{}, Limits: Limits{MaxPayloadBytes: 10}}
	if _, err := NewEnvelope(command, user{}, options); err == nil || !strings.Contains(err.Error(), "limit is 10 bytes") {
		t.Errorf("NewEnvelope error = %v, want the size limit", err)
	}
	options.Limits = Limits{}
	if _, err := NewEnvelope(command, user{}, options); err != nil {
		t.Errorf("NewEnvelope without a limit: %v", err)
	}
}

func TestEnvelopeHidesPayloadForEveryVerb(t *testing.T) {
	t.Parallel()

	envelope, err := NewEnvelope(Command[user, user]("users.create", 1), user{Name: "MARK"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%d", "%x", "%X", "%o", "%b", "%c", "%U"} {
		for _, value := range []any{envelope, &envelope, []Envelope{envelope}} {
			got := fmt.Sprintf(verb, value)
			if !strings.Contains(got, "Payload:<redacted>") {
				t.Errorf("Sprintf(%q, %T) = %q, want the redacted form", verb, value, got)
			}
		}
	}
}

func TestDecodeSeparatesWrongTypeFromInvalidJSON(t *testing.T) {
	t.Parallel()

	command := Command[user, user]("users.create", 1)
	envelope, err := NewEnvelope(command, user{}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	for payload, want := range map[string]string{
		`["MARK"]`: "does not match the message type",
		`{"MARK"`:  "invalid JSON",
		`{} {}`:    "invalid JSON",
	} {
		envelope.Payload = []byte(payload)
		_, err := Decode(envelope, command, nil)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Decode(%s) error = %v, want %q", payload, err, want)
			continue
		}
		if strings.Contains(err.Error(), "MARK") {
			t.Errorf("Decode(%s) error quotes the payload: %v", payload, err)
		}
	}
}
