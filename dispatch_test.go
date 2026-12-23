package staffetta

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

type dispatchResult struct {
	Count int
}

type dispatchOther struct {
	Other string
}

type customHandlerError struct {
	Code int
}

func (e *customHandlerError) Error() string { return fmt.Sprintf("custom handler error %d", e.Code) }

func TestDispatchCallsHandlerAndReturnsTypedResult(t *testing.T) {
	t.Parallel()

	command := Command[user, dispatchResult]("users.create", 1)
	query := Query[user, dispatchResult]("users.get", 1)
	var commandSeen, querySeen string
	builder := NewBuilder()
	builder.Register(command, func(_ context.Context, message user) (dispatchResult, error) {
		commandSeen = message.Name
		return dispatchResult{Count: 1}, nil
	})
	builder.Register(query, func(_ context.Context, message user) (dispatchResult, error) {
		querySeen = message.Name
		return dispatchResult{Count: 2}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	result, err := bus.Dispatch(context.Background(), command, user{Name: "Alice"})
	if err != nil {
		t.Fatalf("Dispatch command: %v", err)
	}
	if result.Count != 1 || commandSeen != "Alice" {
		t.Errorf("command result = %+v, seen = %q", result, commandSeen)
	}
	result, err = bus.Dispatch(context.Background(), query, user{Name: "Bob"})
	if err != nil {
		t.Fatalf("Dispatch query: %v", err)
	}
	if result.Count != 2 || querySeen != "Bob" {
		t.Errorf("query result = %+v, seen = %q", result, querySeen)
	}
}

func TestDispatchMissingHandlerIsErrNoHandler(t *testing.T) {
	t.Parallel()

	command := Command[user, dispatchResult]("users.create", 1)
	bus, err := NewBuilder().Build()
	if err != nil {
		t.Fatalf("Build empty: %v", err)
	}
	_, err = bus.Dispatch(context.Background(), command, user{Name: "Alice"})
	if !errors.Is(err, ErrNoHandler) {
		t.Fatalf("Dispatch unregistered = %v, want ErrNoHandler", err)
	}
	if !containsText(err.Error(), "users.create") {
		t.Errorf("ErrNoHandler text %q does not name the message", err.Error())
	}

	declaredOnly := NewBuilder()
	declaredOnly.Declare(command)
	bus, err = declaredOnly.Build()
	if err != nil {
		t.Fatalf("Build declared: %v", err)
	}
	_, err = bus.Dispatch(context.Background(), command, user{Name: "Alice"})
	if !errors.Is(err, ErrNoHandler) {
		t.Fatalf("Dispatch declared without handler = %v, want ErrNoHandler", err)
	}
}

func TestDispatchKeepsHandlerErrorReachable(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("domain failure")
	typed := &customHandlerError{Code: 42}
	command := Command[user, dispatchResult]("users.create", 1)
	builder := NewBuilder()
	builder.Register(command, func(context.Context, user) (dispatchResult, error) {
		return dispatchResult{}, errors.Join(sentinel, typed)
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	result, err := bus.Dispatch(context.Background(), command, user{Name: "Alice"})
	if !errors.Is(err, sentinel) {
		t.Errorf("Dispatch error %v does not wrap sentinel", err)
	}
	var target *customHandlerError
	if !errors.As(err, &target) || target.Code != 42 {
		t.Errorf("Dispatch error %v does not wrap custom error", err)
	}
	if result != (dispatchResult{}) {
		t.Errorf("result = %+v, want zero", result)
	}
}

func TestDispatchContractMismatchIsAnErrorNotAPanic(t *testing.T) {
	t.Parallel()

	called := false
	command := Command[user, dispatchResult]("users.create", 1)
	handler := func(context.Context, user) (dispatchResult, error) {
		called = true
		return dispatchResult{}, nil
	}
	builder := NewBuilder()
	builder.Register(command, handler)
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	mismatches := []struct {
		call func() error
		name string
	}{
		{
			name: "other version",
			call: func() error {
				_, err := bus.Dispatch(context.Background(), Command[user, dispatchResult]("users.create", 2), user{})
				return err
			},
		},
		{
			name: "other message type",
			call: func() error {
				_, err := bus.Dispatch(context.Background(), Command[dispatchOther, dispatchResult]("users.create", 1), dispatchOther{})
				return err
			},
		},
		{
			name: "other result type",
			call: func() error {
				_, err := bus.Dispatch(context.Background(), Command[user, dispatchOther]("users.create", 1), user{})
				return err
			},
		},
		{
			name: "other kind",
			call: func() error {
				_, err := bus.Dispatch(context.Background(), Query[user, dispatchResult]("users.create", 1), user{})
				return err
			},
		},
	}
	for _, tc := range mismatches {
		if err := tc.call(); err == nil {
			t.Errorf("%s: got nil error", tc.name)
		}
	}
	if called {
		t.Error("a mismatched contract called the handler")
	}
}

func TestDispatchDoesNotRecoverHandlerPanics(t *testing.T) {
	t.Parallel()

	command := Command[user, dispatchResult]("users.create", 1)
	builder := NewBuilder()
	builder.Register(command, func(context.Context, user) (dispatchResult, error) {
		panic("handler panic")
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() {
		if recovered := recover(); recovered == nil {
			t.Error("Dispatch recovered a handler panic")
		}
	}()
	_, _ = bus.Dispatch(context.Background(), command, user{})
}

func TestPublishCallsSubscribersInRegistrationOrder(t *testing.T) {
	t.Parallel()

	event := Event[user]("users.changed", 1)
	var order []int
	builder := NewBuilder()
	for index := range 3 {
		builder.Subscribe(event, func(context.Context, user) error {
			order = append(order, index)
			return nil
		})
	}
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if err := bus.Publish(context.Background(), event, user{Name: "Alice"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if got := fmt.Sprint(order); got != "[0 1 2]" {
		t.Errorf("subscriber order = %v, want [0 1 2]", order)
	}
}

func TestPublishJoinsErrorsAndContinues(t *testing.T) {
	t.Parallel()

	sentinelA := errors.New("first failure")
	sentinelB := errors.New("third failure")
	typedB := &customHandlerError{Code: 9}
	var order []int
	event := Event[user]("users.changed", 1)
	builder := NewBuilder()
	builder.Subscribe(event, func(context.Context, user) error {
		order = append(order, 1)
		return sentinelA
	})
	builder.Subscribe(event, func(context.Context, user) error {
		order = append(order, 2)
		return nil
	})
	builder.Subscribe(event, func(context.Context, user) error {
		order = append(order, 3)
		return errors.Join(sentinelB, typedB)
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	err = bus.Publish(context.Background(), event, user{Name: "Alice"})
	if !errors.Is(err, sentinelA) || !errors.Is(err, sentinelB) {
		t.Errorf("Publish error %v does not join both sentinels", err)
	}
	var target *customHandlerError
	if !errors.As(err, &target) || target.Code != 9 {
		t.Errorf("Publish error %v does not wrap custom error", err)
	}
	if got := fmt.Sprint(order); got != "[1 2 3]" {
		t.Errorf("subscriber order = %v, want [1 2 3]", order)
	}
}

func TestPublishWithoutSubscribersIsNotAnError(t *testing.T) {
	t.Parallel()

	event := Event[user]("users.changed", 1)
	builder := NewBuilder()
	builder.Declare(event)
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if err := bus.Publish(context.Background(), event, user{}); err != nil {
		t.Errorf("Publish declared event without subscribers: %v", err)
	}
	if err := bus.Publish(context.Background(), Event[user]("users.unregistered", 1), user{}); err != nil {
		t.Errorf("Publish unregistered event: %v", err)
	}
}

func TestPublishStopsWhenContextIsAlreadyCancelled(t *testing.T) {
	t.Parallel()

	called := false
	event := Event[user]("users.changed", 1)
	builder := NewBuilder()
	builder.Subscribe(event, func(context.Context, user) error {
		called = true
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := bus.Publish(ctx, event, user{}); !errors.Is(err, context.Canceled) {
		t.Errorf("Publish with cancelled context = %v, want context.Canceled", err)
	}
	if called {
		t.Error("Publish called a subscriber after cancellation")
	}
}

func TestPublishStopsBeforeNextSubscriberAfterCancellation(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("first failure")
	var order []int
	event := Event[user]("users.changed", 1)
	builder := NewBuilder()
	ctx, cancel := context.WithCancel(context.Background())
	builder.Subscribe(event, func(context.Context, user) error {
		order = append(order, 1)
		cancel()
		return sentinel
	})
	builder.Subscribe(event, func(context.Context, user) error {
		order = append(order, 2)
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	err = bus.Publish(ctx, event, user{})
	if !errors.Is(err, sentinel) {
		t.Errorf("Publish error %v does not include subscriber error", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Publish error %v does not include context error", err)
	}
	if got := fmt.Sprint(order); got != "[1]" {
		t.Errorf("subscriber order = %v, want [1]", order)
	}
}

func TestPublishContractMismatchIsAnError(t *testing.T) {
	t.Parallel()

	called := false
	event := Event[user]("users.changed", 1)
	builder := NewBuilder()
	builder.Subscribe(event, func(context.Context, user) error {
		called = true
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if err := bus.Publish(context.Background(), Event[user]("users.changed", 2), user{}); err == nil {
		t.Error("Publish with another version: got nil error")
	}
	if err := bus.Publish(context.Background(), Event[dispatchOther]("users.changed", 1), dispatchOther{}); err == nil {
		t.Error("Publish with another message type: got nil error")
	}
	if called {
		t.Error("a mismatched event contract called a subscriber")
	}
}

func TestBusIsImmutableAfterBuildAndSafeConcurrently(t *testing.T) {
	t.Parallel()

	command := Command[user, dispatchResult]("users.create", 1)
	event := Event[user]("users.changed", 1)
	var result atomic.Int64
	builder := NewBuilder()
	builder.Register(command, func(context.Context, user) (dispatchResult, error) {
		return dispatchResult{Count: 1}, nil
	})
	builder.Subscribe(event, func(context.Context, user) error {
		result.Add(1)
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	builder.Register(command, func(context.Context, user) (dispatchResult, error) {
		return dispatchResult{Count: 99}, nil
	})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			got, dispatchErr := bus.Dispatch(context.Background(), command, user{})
			if dispatchErr != nil {
				t.Errorf("Dispatch: %v", dispatchErr)
				return
			}
			if got.Count != 1 {
				t.Errorf("Dispatch after second Register = %+v, want Count 1", got)
			}
		}()
		go func() {
			defer wg.Done()
			if publishErr := bus.Publish(context.Background(), event, user{}); publishErr != nil {
				t.Errorf("Publish: %v", publishErr)
			}
		}()
	}
	wg.Wait()
	if result.Load() != 8 {
		t.Errorf("subscriber calls = %d, want 8", result.Load())
	}
}

func containsText(text, part string) bool {
	for index := 0; index+len(part) <= len(text); index++ {
		if text[index:index+len(part)] == part {
			return true
		}
	}
	return false
}
