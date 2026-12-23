package staffetta_test

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/memory"
	"github.com/concertalis/staffetta/worker"
)

type exampleCreateUser struct {
	Name string
}

type exampleUserCreated struct {
	Greeting string
}

func ExampleBus_Dispatch() {
	contract := staffetta.Command[exampleCreateUser, exampleUserCreated]("users.create", 1)
	builder := staffetta.NewBuilder()
	builder.Register(contract, func(_ context.Context, message exampleCreateUser) (exampleUserCreated, error) {
		return exampleUserCreated{Greeting: "Hello " + message.Name}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	result, err := bus.Dispatch(context.Background(), contract, exampleCreateUser{Name: "Alice"})
	if err != nil {
		panic(err)
	}
	fmt.Println(result.Greeting)
	// Output:
	// Hello Alice
}

func ExampleBus_Publish() {
	event := staffetta.Event[exampleCreateUser]("users.changed", 1)
	var order []string
	builder := staffetta.NewBuilder()
	builder.Subscribe(event, func(context.Context, exampleCreateUser) error {
		order = append(order, "audit")
		return nil
	})
	builder.Subscribe(event, func(context.Context, exampleCreateUser) error {
		order = append(order, "mail")
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	if err := bus.Publish(context.Background(), event, exampleCreateUser{Name: "Alice"}); err != nil {
		panic(err)
	}
	fmt.Println(strings.Join(order, ","))
	// Output:
	// audit,mail
}

func ExampleSender_Send() {
	transport := memory.New(memory.Options{})
	contract := staffetta.Command[exampleCreateUser, exampleUserCreated]("users.create", 1).OnQueue("commands")
	handled := make(chan string, 1)
	builder := staffetta.NewBuilder()
	builder.Register(contract, func(_ context.Context, message exampleCreateUser) (exampleUserCreated, error) {
		greeting := "Hello " + message.Name
		handled <- greeting
		return exampleUserCreated{Greeting: greeting}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	sender, err := staffetta.NewSender(transport, staffetta.DefaultEnvelopeOptions())
	if err != nil {
		panic(err)
	}
	w, err := worker.New("mail", bus, transport, worker.Options{Queues: []string{"commands"}})
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	if _, sendErr := sender.Send(context.Background(), contract, exampleCreateUser{Name: "Alice"}, staffetta.SendOptions{}); sendErr != nil {
		panic(sendErr)
	}
	fmt.Println(<-handled)
	cancel()
	if runErr := <-done; runErr != nil {
		panic(runErr)
	}
	// Output:
	// Hello Alice
}

type exampleUserV1 struct {
	Name string
}

type exampleUserV2 struct {
	FullName string
}

func ExampleBuilder_Upcast() {
	contract := staffetta.Command[exampleUserV2, exampleUserCreated]("users.create", 2)
	builder := staffetta.NewBuilder()
	builder.Upcast("users.create", 1, func(from exampleUserV1) (exampleUserV2, error) {
		return exampleUserV2{FullName: from.Name}, nil
	})
	builder.Register(contract, func(_ context.Context, message exampleUserV2) (exampleUserCreated, error) {
		fmt.Println("handler got " + message.FullName)
		return exampleUserCreated{Greeting: "Hello " + message.FullName}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	envelope, err := staffetta.NewEnvelope(
		staffetta.Command[exampleUserV1, exampleUserCreated]("users.create", 1),
		exampleUserV1{Name: "Alice"},
		staffetta.DefaultEnvelopeOptions(),
	)
	if err != nil {
		panic(err)
	}
	if processErr := bus.Process(context.Background(), envelope, nil); processErr != nil {
		panic(processErr)
	}
	// Output:
	// handler got Alice
}

func ExamplePermanent() {
	cause := errors.New("address is invalid")
	marked := staffetta.Permanent(cause)
	fmt.Println(staffetta.IsPermanent(marked), errors.Is(marked, cause))
	// Output:
	// true true
}

func ExampleMessageInfoFrom() {
	contract := staffetta.Command[exampleCreateUser, exampleUserCreated]("users.create", 1)
	builder := staffetta.NewBuilder()
	builder.Register(contract, func(ctx context.Context, message exampleCreateUser) (exampleUserCreated, error) {
		info, ok := staffetta.MessageInfoFrom(ctx)
		fmt.Println(info.Name, info.Version, info.Attempt, ok, info.ID == info.CorrelationID, message.Name)
		return exampleUserCreated{}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	envelope, err := staffetta.NewEnvelope(contract, exampleCreateUser{Name: "Alice"}, staffetta.DefaultEnvelopeOptions())
	if err != nil {
		panic(err)
	}
	envelope.Attempt = 2
	if err := bus.Process(context.Background(), envelope, nil); err != nil {
		panic(err)
	}
	// Output:
	// users.create 1 2 true true Alice
}

func ExampleBus_Process() {
	contract := staffetta.Command[exampleCreateUser, exampleUserCreated]("users.create", 1)
	builder := staffetta.NewBuilder()
	builder.Register(contract, func(_ context.Context, message exampleCreateUser) (exampleUserCreated, error) {
		fmt.Println("handled " + message.Name)
		return exampleUserCreated{Greeting: "Hello " + message.Name}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	envelope, err := staffetta.NewEnvelope(contract, exampleCreateUser{Name: "Alice"}, staffetta.DefaultEnvelopeOptions())
	if err != nil {
		panic(err)
	}
	if err := bus.Process(context.Background(), envelope, nil); err != nil {
		panic(err)
	}
	// Output:
	// handled Alice
}
