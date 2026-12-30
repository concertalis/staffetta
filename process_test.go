package staffetta

import (
	"context"
	"errors"
	"strings"
	"testing"
	"uuid"
)

func TestProcessCommandRunsHandlerWithMessageInfo(t *testing.T) {
	t.Parallel()

	command := Command[user, commandResult]("users.create", 1)
	envelope, err := NewEnvelope(command, user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	envelope.Attempt = 3
	envelope.CausationID = uuid.New()
	called := 0
	var got MessageInfo
	builder := NewBuilder()
	builder.Register(command, func(ctx context.Context, input user) (commandResult, error) {
		called++
		info, ok := MessageInfoFrom(ctx)
		if !ok {
			t.Error("MessageInfoFrom returned false in the handler")
		}
		got = info
		return commandResult{OK: input.Name == "Alice"}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if err := bus.Process(t.Context(), envelope, nil); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if called != 1 {
		t.Fatalf("handler called %d times, want 1", called)
	}
	want := MessageInfo{
		ID:            envelope.ID,
		CorrelationID: envelope.CorrelationID,
		CausationID:   envelope.CausationID,
		Name:          "users.create",
		Version:       1,
		Attempt:       3,
	}
	if got != want {
		t.Errorf("MessageInfo = %+v, want %+v", got, want)
	}
}

func TestProcessDeliversNilInterfaceMessages(t *testing.T) {
	t.Parallel()

	command := Command[any, commandResult]("users.create", 1)
	event := Event[any]("users.changed", 1)
	builder := NewBuilder()
	var commands, events int
	builder.Register(command, func(_ context.Context, input any) (commandResult, error) {
		commands++
		if input != nil {
			t.Errorf("command input = %v, want nil", input)
		}
		return commandResult{}, nil
	})
	builder.Subscribe(event, func(_ context.Context, input any) error {
		events++
		if input != nil {
			t.Errorf("event input = %v, want nil", input)
		}
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	cmd, err := NewEnvelope(command, nil, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	evt, err := NewEventEnvelope(event, nil, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEventEnvelope: %v", err)
	}
	for _, envelope := range []Envelope{cmd, evt} {
		if err := bus.Process(t.Context(), envelope, nil); err != nil {
			t.Errorf("Process %s: %v", envelope.Name, err)
		}
	}
	if commands != 1 || events != 1 {
		t.Errorf("calls = %d commands, %d events; want one each", commands, events)
	}
}

func TestProcessHandlerErrorStaysReachable(t *testing.T) {
	t.Parallel()

	handlerErr := errors.New("handler failed")
	command := Command[user, commandResult]("users.create", 1)
	builder := NewBuilder()
	builder.Register(command, func(context.Context, user) (commandResult, error) {
		return commandResult{}, handlerErr
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEnvelope(command, user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	if err := bus.Process(t.Context(), envelope, nil); !errors.Is(err, handlerErr) {
		t.Errorf("Process error = %v, want handler error reachable", err)
	}
}

func TestProcessEventRunsEverySubscriberAndRepeatsAll(t *testing.T) {
	t.Parallel()

	firstErr := errors.New("first failed")
	event := Event[user]("users.changed", 1)
	calls := [2]int{}
	builder := NewBuilder()
	builder.Subscribe(event, func(context.Context, user) error {
		calls[0]++
		return firstErr
	})
	builder.Subscribe(event, func(context.Context, user) error {
		calls[1]++
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEventEnvelope(event, user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEventEnvelope: %v", err)
	}
	for attempt := 1; attempt <= 2; attempt++ {
		processErr := bus.Process(t.Context(), envelope, nil)
		if !errors.Is(processErr, firstErr) {
			t.Errorf("attempt %d Process error = %v, want first handler error", attempt, processErr)
		}
		if calls != [2]int{attempt, attempt} {
			t.Errorf("attempt %d calls = %v, want both subscribers on every attempt", attempt, calls)
		}
	}
}

func TestProcessEventWithoutSubscriberIsNoHandler(t *testing.T) {
	t.Parallel()

	event := Event[user]("users.changed", 1)
	builder := NewBuilder()
	builder.Declare(event)
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEventEnvelope(event, user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEventEnvelope: %v", err)
	}
	if processErr := bus.Process(t.Context(), envelope, nil); !errors.Is(processErr, ErrNoHandler) {
		t.Errorf("Process event without subscriber = %v, want ErrNoHandler", processErr)
	}
	builder = NewBuilder()
	builder.Declare(Command[user, commandResult]("users.create", 1))
	emptyBus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build empty: %v", err)
	}
	commandEnvelope, err := NewEnvelope(Command[user, commandResult]("users.create", 1), user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	if processErr := emptyBus.Process(t.Context(), commandEnvelope, nil); !errors.Is(processErr, ErrNoHandler) {
		t.Errorf("Process declared command without handler = %v, want ErrNoHandler", processErr)
	}
}

func TestProcessFailureCategoriesAreDistinct(t *testing.T) {
	t.Parallel()

	command := Command[user, commandResult]("users.create", 1)
	builder := NewBuilder()
	builder.Register(command, func(context.Context, user) (commandResult, error) {
		return commandResult{}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	valid, err := NewEnvelope(command, user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}

	invalid := valid
	invalid.ContentType = ""
	if err := bus.Process(t.Context(), invalid, nil); !errors.Is(err, ErrInvalidEnvelope) {
		t.Errorf("invalid envelope error = %v, want ErrInvalidEnvelope", err)
	}

	wrongType := valid
	wrongType.Payload = []byte(`["MARKER-IN-PAYLOAD"]`)
	if err := bus.Process(t.Context(), wrongType, nil); !errors.Is(err, ErrDecode) {
		t.Errorf("wrong payload type error = %v, want ErrDecode", err)
	}

	broken := valid
	broken.Payload = []byte(`{"Name": "MARKER-IN-PAYLOAD"`)
	if err := bus.Process(t.Context(), broken, nil); !errors.Is(err, ErrDecode) {
		t.Errorf("broken JSON error = %v, want ErrDecode", err)
	}

	wrongContent := valid
	wrongContent.ContentType = "application/other"
	if err := bus.Process(t.Context(), wrongContent, nil); !errors.Is(err, ErrInvalidEnvelope) {
		t.Errorf("content type mismatch error = %v, want ErrInvalidEnvelope", err)
	}

	unknown := valid
	unknown.Name = "orders.unknown"
	if err := bus.Process(t.Context(), unknown, nil); !errors.Is(err, ErrUnknownMessage) {
		t.Errorf("unknown message error = %v, want ErrUnknownMessage", err)
	}

	unknownVersion := valid
	unknownVersion.Version = 2
	if err := bus.Process(t.Context(), unknownVersion, nil); !errors.Is(err, ErrUnknownMessage) {
		t.Errorf("unknown version error = %v, want ErrUnknownMessage", err)
	}

	for name, sentinel := range map[string]error{
		"invalid envelope": ErrInvalidEnvelope,
		"decode":           ErrDecode,
		"unknown message":  ErrUnknownMessage,
		"no handler":       ErrNoHandler,
	} {
		if errors.Is(ErrInvalidEnvelope, sentinel) && name != "invalid envelope" {
			t.Errorf("%s and invalid envelope are not distinct", name)
		}
		if errors.Is(ErrDecode, sentinel) && name != "decode" {
			t.Errorf("%s and decode are not distinct", name)
		}
		if errors.Is(ErrUnknownMessage, sentinel) && name != "unknown message" {
			t.Errorf("%s and unknown message are not distinct", name)
		}
		if errors.Is(ErrNoHandler, sentinel) && name != "no handler" {
			t.Errorf("%s and no handler are not distinct", name)
		}
	}
}

func TestProcessErrorsNeverQuotePayloadOrHeaders(t *testing.T) {
	t.Parallel()

	command := Command[user, commandResult]("users.create", 1)
	builder := NewBuilder()
	builder.Register(command, func(context.Context, user) (commandResult, error) {
		return commandResult{}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEnvelope(command, user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	const marker = "SECRET-MARKER"
	envelope.Headers = map[string]string{"tenant": marker, "": marker}
	envelope.Payload = []byte(marker)
	for _, item := range []Envelope{envelope} {
		processErr := bus.Process(t.Context(), item, nil)
		if processErr == nil {
			t.Fatal("Process returned nil")
		}
		if strings.Contains(processErr.Error(), marker) {
			t.Errorf("Process error leaks marker: %v", processErr)
		}
	}
	envelope = validEnvelope()
	envelope.Payload = []byte(marker)
	if processErr := bus.Process(t.Context(), envelope, nil); processErr == nil || strings.Contains(processErr.Error(), marker) {
		t.Errorf("Process with marker payload = %v, want a safe error", processErr)
	}
	envelope = validEnvelope()
	envelope.Name = "users.create"
	envelope.Payload = []byte(marker)
	envelope.ContentType = "application/json"
	if processErr := bus.Process(t.Context(), envelope, nil); processErr == nil || strings.Contains(processErr.Error(), marker) {
		t.Errorf("Process with marker payload = %v, want a safe error", processErr)
	}
}

func TestProcessNestedSendSetsCausationAndKeepsCorrelation(t *testing.T) {
	t.Parallel()

	transport := &captureTransport{}
	sender, err := NewSender(transport, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	incoming := Command[user, commandResult]("users.create", 1).OnQueue("commands")
	outgoing := Command[user, commandResult]("orders.create", 1).OnQueue("orders")
	builder := NewBuilder()
	builder.Register(incoming, func(ctx context.Context, input user) (commandResult, error) {
		if _, sendErr := sender.Send(ctx, outgoing, input, SendOptions{}); sendErr != nil {
			return commandResult{}, sendErr
		}
		return commandResult{OK: true}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEnvelope(incoming, user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	correlation := uuid.New()
	envelope.CorrelationID = correlation
	if err := bus.Process(t.Context(), envelope, nil); err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(transport.published) != 1 {
		t.Fatalf("published %d messages, want 1", len(transport.published))
	}
	published := transport.published[0].envelope
	if published.CausationID != envelope.ID || published.CorrelationID != correlation {
		t.Errorf("nested send causation/correlation = %s/%s, want %s/%s", published.CausationID, published.CorrelationID, envelope.ID, correlation)
	}
}

func TestProcessRespectsContextCancellation(t *testing.T) {
	t.Parallel()

	called := false
	command := Command[user, commandResult]("users.create", 1)
	builder := NewBuilder()
	builder.Register(command, func(context.Context, user) (commandResult, error) {
		called = true
		return commandResult{}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEnvelope(command, user{Name: "Alice"}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := bus.Process(ctx, envelope, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("Process with cancelled context = %v, want context.Canceled", err)
	}
	if called {
		t.Error("Process called the handler with a cancelled context")
	}
}
