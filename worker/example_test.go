package worker_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/memory"
	"github.com/concertalis/staffetta/worker"
)

type exampleJob struct {
	Name string
}

type exampleResult struct {
	Greeting string
}

func ExampleWorker_Run() {
	type createUser struct{ Name string }
	type userCreated struct{ Greeting string }

	transport := memory.New(memory.Options{})
	contract := staffetta.Command[createUser, userCreated]("users.create", 1).OnQueue("users")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	builder := staffetta.NewBuilder()
	builder.Register(contract, func(_ context.Context, message createUser) (userCreated, error) {
		fmt.Println("handled", message.Name)
		cancel() // Stop after one message. A real worker runs until shutdown.
		return userCreated{Greeting: "Hello " + message.Name}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	sender, err := staffetta.NewSender(transport, staffetta.DefaultEnvelopeOptions())
	if err != nil {
		panic(err)
	}
	w, err := worker.New("users", bus, transport, worker.Options{Queues: []string{"users"}})
	if err != nil {
		panic(err)
	}
	if _, sendErr := sender.Send(ctx, contract, createUser{Name: "Alice"}, staffetta.SendOptions{}); sendErr != nil {
		panic(sendErr)
	}
	// Run lets the running handler finish before it returns.
	if runErr := w.Run(ctx); runErr != nil {
		panic(runErr)
	}
	// Output:
	// handled Alice
}

func ExampleWorker_Run_retry() {
	transport := memory.New(memory.Options{})
	contract := staffetta.Command[exampleJob, exampleResult]("jobs.run", 1).OnQueue("jobs")
	handled := make(chan string, 1)
	var attempts atomic.Int32
	builder := staffetta.NewBuilder()
	builder.Register(contract, func(_ context.Context, message exampleJob) (exampleResult, error) {
		attempt := attempts.Add(1)
		if attempt == 1 {
			return exampleResult{}, errors.New("temporary failure")
		}
		greeting := fmt.Sprintf("Hello %s after %d attempts", message.Name, attempt)
		handled <- greeting
		return exampleResult{Greeting: greeting}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	sender, err := staffetta.NewSender(transport, staffetta.DefaultEnvelopeOptions())
	if err != nil {
		panic(err)
	}
	w, err := worker.New("mail", bus, transport, worker.Options{
		Queues:    []string{"jobs"},
		RetryBase: time.Nanosecond,
		RetryMax:  time.Nanosecond,
	})
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	if _, sendErr := sender.Send(context.Background(), contract, exampleJob{Name: "Alice"}, staffetta.SendOptions{}); sendErr != nil {
		panic(sendErr)
	}
	fmt.Println(<-handled)
	cancel()
	if runErr := <-done; runErr != nil {
		panic(runErr)
	}
	// Output:
	// Hello Alice after 2 attempts
}

func ExampleWorker_Run_deadLetterReplay() {
	transport := memory.New(memory.Options{})
	contract := staffetta.Command[exampleJob, exampleResult]("jobs.run", 1).OnQueue("jobs")
	handled := make(chan string, 1)
	deadLetters := make(chan worker.Observation, 1)
	var attempts atomic.Int32
	builder := staffetta.NewBuilder()
	builder.Register(contract, func(_ context.Context, message exampleJob) (exampleResult, error) {
		if attempts.Add(1) == 1 {
			return exampleResult{}, errors.New("invalid request")
		}
		greeting := "Hello " + message.Name
		handled <- greeting
		return exampleResult{Greeting: greeting}, nil
	})
	bus, err := builder.Build()
	if err != nil {
		panic(err)
	}
	sender, err := staffetta.NewSender(transport, staffetta.DefaultEnvelopeOptions())
	if err != nil {
		panic(err)
	}
	w, err := worker.New("mail", bus, transport, worker.Options{
		Queues:      []string{"jobs"},
		MaxAttempts: 1,
		Observe: func(observation worker.Observation) {
			if observation.Outcome == worker.OutcomeDeadLetter {
				deadLetters <- observation
			}
		},
	})
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	if _, sendErr := sender.Send(context.Background(), contract, exampleJob{Name: "Alice"}, staffetta.SendOptions{}); sendErr != nil {
		panic(sendErr)
	}
	<-deadLetters
	letters, err := transport.DeadLetters("jobs")
	if err != nil {
		panic(err)
	}
	if replayErr := transport.ReplayDeadLetters("jobs", []uuid.UUID{letters[0].ID}); replayErr != nil {
		panic(replayErr)
	}
	fmt.Println(<-handled)
	cancel()
	if runErr := <-done; runErr != nil {
		panic(runErr)
	}
	// Output:
	// Hello Alice
}
