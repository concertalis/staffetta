package memory_test

import (
	"context"
	"fmt"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/memory"
)

func deadLetterSetup() (*memory.Transport, uuid.UUID) {
	transport := memory.New(memory.Options{})
	contract := staffetta.Command[string, bool]("jobs.run", 1)
	envelope, err := staffetta.NewEnvelope(contract, "work", staffetta.DefaultEnvelopeOptions())
	if err != nil {
		panic(err)
	}
	if publishErr := transport.Publish(context.Background(), "jobs", envelope, 0); publishErr != nil {
		panic(publishErr)
	}
	delivery, err := transport.Receive(context.Background(), "jobs", time.Minute)
	if err != nil {
		panic(err)
	}
	if err := transport.DeadLetter(context.Background(), delivery.Lease, staffetta.ReasonAttempts); err != nil {
		panic(err)
	}
	return transport, envelope.ID
}

func ExampleTransport_DeadLetters() {
	transport, _ := deadLetterSetup()
	letters, err := transport.DeadLetters("jobs")
	if err != nil {
		panic(err)
	}
	for _, letter := range letters {
		fmt.Printf("%s v%d attempt %d reason %s\n", letter.Name, letter.Version, letter.Attempt, letter.Reason)
	}
	// Output:
	// jobs.run v1 attempt 1 reason attempts
}

func ExampleTransport_Counts() {
	transport, _ := deadLetterSetup()
	counts, err := transport.Counts("jobs")
	if err != nil {
		panic(err)
	}
	fmt.Printf("waiting=%d dead=%d\n", counts.Waiting, counts.Dead)
	// Output:
	// waiting=0 dead=1
}

func ExampleTransport_ReplayDeadLetters() {
	transport, id := deadLetterSetup()
	if replayErr := transport.ReplayDeadLetters("jobs", []uuid.UUID{id}); replayErr != nil {
		panic(replayErr)
	}
	delivery, err := transport.Receive(context.Background(), "jobs", time.Minute)
	if err != nil {
		panic(err)
	}
	fmt.Printf("%s v%d attempt %d\n", delivery.Envelope.Name, delivery.Envelope.Version, delivery.Envelope.Attempt)
	if ackErr := transport.Ack(context.Background(), delivery.Lease); ackErr != nil {
		panic(ackErr)
	}
	letters, err := transport.DeadLetters("jobs")
	if err != nil {
		panic(err)
	}
	fmt.Println("dead letters after replay:", len(letters))
	// Output:
	// jobs.run v1 attempt 1
	// dead letters after replay: 0
}
