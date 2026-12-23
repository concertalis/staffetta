package staffetta

import (
	"context"
	"strings"
	"testing"
)

type user struct {
	Name string
}

type other struct {
	ID int
}

type empty struct{}

type commandResult struct {
	OK bool
}

type otherResult struct {
	Count int
}

func namedPublisher(context.Context, user) error { return nil }

func TestWireNameGrammar(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"users.create", "users.create_v2", "a", "a1.b2_c", "orders.v2.create"} {
		builder := NewBuilder()
		builder.Register(Command[user, commandResult](name, 1), func(context.Context, user) (commandResult, error) {
			return commandResult{}, nil
		})
		if _, err := builder.Build(); err != nil {
			t.Errorf("Build with valid name %q: %v", name, err)
		}
	}
	for _, name := range []string{
		"", " ", "Users.create", "users..create", ".users", "users.",
		"users.create:now", "1users.create", "users.Create", "users.cr-eate",
		"users.create ", " users.create", "users.create\n", "users.créate",
	} {
		builder := NewBuilder()
		builder.Register(Command[user, commandResult](name, 1), func(context.Context, user) (commandResult, error) {
			return commandResult{}, nil
		})
		if _, err := builder.Build(); err == nil {
			t.Errorf("Build with invalid name %q: got nil error", name)
		}
	}
}

func TestContractVersionMustBePositive(t *testing.T) {
	t.Parallel()

	for _, version := range []int{0, -1} {
		builder := NewBuilder()
		builder.Declare(Event[user]("users.changed", version))
		if _, err := builder.Build(); err == nil {
			t.Errorf("Build with version %d: got nil error", version)
		}
	}
}

func TestContractConflictRefused(t *testing.T) {
	t.Parallel()

	handler := func(context.Context, user) (commandResult, error) { return commandResult{}, nil }
	otherHandler := func(context.Context, other) (commandResult, error) { return commandResult{}, nil }
	otherResultHandler := func(context.Context, user) (otherResult, error) { return otherResult{}, nil }

	cases := []struct {
		build func(*Builder)
		name  string
	}{
		{
			name: "kind",
			build: func(b *Builder) {
				b.Register(Command[user, commandResult]("users.create", 1), handler)
				b.Declare(Query[user, commandResult]("users.create", 1))
			},
		},
		{
			name: "version",
			build: func(b *Builder) {
				b.Register(Command[user, commandResult]("users.create", 1), handler)
				b.Declare(Command[user, commandResult]("users.create", 2))
			},
		},
		{
			name: "message type",
			build: func(b *Builder) {
				b.Register(Command[user, commandResult]("users.create", 1), handler)
				b.Register(Command[other, commandResult]("users.create", 1), otherHandler)
			},
		},
		{
			name: "result type",
			build: func(b *Builder) {
				b.Register(Command[user, commandResult]("users.create", 1), handler)
				b.Register(Command[user, otherResult]("users.create", 1), otherResultHandler)
			},
		},
		{
			name: "two command handlers",
			build: func(b *Builder) {
				b.Register(Command[user, commandResult]("users.create", 1), handler)
				b.Register(Command[user, commandResult]("users.create", 1), handler)
			},
		},
		{
			name: "two query handlers",
			build: func(b *Builder) {
				b.Register(Query[user, commandResult]("users.get", 1), handler)
				b.Register(Query[user, commandResult]("users.get", 1), handler)
			},
		},
	}
	for _, tc := range cases {
		builder := NewBuilder()
		tc.build(builder)
		if _, err := builder.Build(); err == nil {
			t.Errorf("%s conflict: got nil error", tc.name)
		}
	}
}

func TestBuildAllowsRepeatedDeclarationsAndMultipleSubscribers(t *testing.T) {
	t.Parallel()

	command := Command[user, commandResult]("users.create", 1)
	event := Event[user]("users.changed", 1)
	builder := NewBuilder()
	builder.Declare(command)
	builder.Declare(command)
	builder.Register(command, func(context.Context, user) (commandResult, error) { return commandResult{}, nil })
	builder.Subscribe(event, func(context.Context, user) error { return nil })
	builder.Subscribe(event, func(context.Context, user) error { return nil })
	builder.Declare(event)
	if _, err := builder.Build(); err != nil {
		t.Fatalf("Build: %v", err)
	}
}

func TestBuildRefusesNilHandlersAndBadPublishers(t *testing.T) {
	t.Parallel()

	var nilHandler func(context.Context, user) (commandResult, error)
	var nilSubscriber func(context.Context, user) error
	cases := []struct {
		build func(*Builder)
		name  string
	}{
		{func(b *Builder) { b.Register(Command[user, commandResult]("users.create", 1), nilHandler) }, "nil command handler"},
		{func(b *Builder) { b.Register(Query[user, commandResult]("users.get", 1), nilHandler) }, "nil query handler"},
		{func(b *Builder) { b.Subscribe(Event[user]("users.changed", 1), nilSubscriber) }, "nil event subscriber"},
		{func(b *Builder) { b.DeclarePublisher(Event[user]("users.changed", 1), nil) }, "nil publisher"},
		{func(b *Builder) { b.DeclarePublisher(Event[user]("users.changed", 1), "not a function") }, "non-function publisher"},
		{func(b *Builder) {
			b.DeclarePublisher(Event[user]("users.changed", 1), func(context.Context, user) error { return nil })
		}, "anonymous publisher"},
	}
	for _, tc := range cases {
		builder := NewBuilder()
		tc.build(builder)
		if _, err := builder.Build(); err == nil {
			t.Errorf("%s: got nil error", tc.name)
		}
	}

	builder := NewBuilder()
	builder.DeclarePublisher(Event[user]("users.changed", 1), func(context.Context, user) error { return nil }).
		HandlerSymbol("example.com/users.Publish")
	builder.DeclarePublisher(Event[user]("users.changed", 1), namedPublisher)
	if _, err := builder.Build(); err != nil {
		t.Fatalf("Build with named publisher: %v", err)
	}
}

func TestBuildReportsEveryProblemAtOnce(t *testing.T) {
	t.Parallel()

	var nilHandler func(context.Context, user) (commandResult, error)
	builder := NewBuilder()
	builder.Register(Command[user, commandResult]("Bad.Name", 1), nilHandler)
	builder.Register(Command[user, commandResult]("users.create", 0), nilHandler)
	builder.Register(Command[user, commandResult]("users.create", 1), func(context.Context, user) (commandResult, error) {
		return commandResult{}, nil
	})
	builder.Register(Command[user, commandResult]("users.create", 1), func(context.Context, user) (commandResult, error) {
		return commandResult{}, nil
	})
	_, err := builder.Build()
	if err == nil {
		t.Fatal("Build: got nil error")
	}
	text := err.Error()
	for _, part := range []string{"Bad.Name", "users.create", "nil handler", "two handlers"} {
		if !strings.Contains(text, part) {
			t.Errorf("Build error %q does not mention %q", text, part)
		}
	}
}

func TestTypeNamesStripMarkersAndSkipEmptyStructs(t *testing.T) {
	t.Parallel()

	value := Command[user, *user]("users.value", 1)
	pointer := Command[*user, []user]("users.pointer", 1)
	slice := Command[[]user, []*user]("users.slice", 1)
	both := Command[[]*user, user]("users.both", 1)
	if got, want := value.MessageType(), pointer.MessageType(); got != want {
		t.Errorf("value and pointer message types differ: %q vs %q", got, want)
	}
	if got, want := slice.MessageType(), both.MessageType(); got != want {
		t.Errorf("slice and slice-of-pointer message types differ: %q vs %q", got, want)
	}
	if got := value.ResultType(); got != "staffetta.user" {
		t.Errorf("ResultType = %q, want staffetta.user", got)
	}
	if got := Command[empty, empty]("users.empty", 1); got.MessageType() != "" || got.ResultType() != "" {
		t.Errorf("empty struct types = %q / %q, want both empty", got.MessageType(), got.ResultType())
	}
	if got := Event[empty]("users.empty_event", 1); got.MessageType() != "" || got.ResultType() != "" {
		t.Errorf("empty event types = %q / %q, want both empty", got.MessageType(), got.ResultType())
	}
}

func TestContractsExposeDefinitionAccessors(t *testing.T) {
	t.Parallel()

	command := Command[user, commandResult]("users.create", 2)
	query := Query[user, commandResult]("users.get", 3)
	event := Event[user]("users.changed", 4)
	if command.Kind() != KindCommand || query.Kind() != KindQuery || event.Kind() != KindEvent {
		t.Fatal("contract kinds are wrong")
	}
	if command.Name() != "users.create" || command.Version() != 2 || command.MessageType() != "staffetta.user" || command.ResultType() != "staffetta.commandResult" {
		t.Errorf("command accessors = %q %d %q %q", command.Name(), command.Version(), command.MessageType(), command.ResultType())
	}
	if event.ResultType() != "" {
		t.Errorf("event ResultType = %q, want empty", event.ResultType())
	}
}
