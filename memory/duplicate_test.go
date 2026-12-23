package memory

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
)

func TestPublishRefusesRepeatedIDAndKeepsTheFirst(t *testing.T) {
	t.Parallel()

	contract := staffetta.Command[string, bool]("jobs.run", 1)
	first, err := staffetta.NewEnvelope(contract, "first", staffetta.EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	second := first
	second.Payload = []byte(`"second"`)
	transport := New(Options{MaxMessages: 1})
	publishRepeated := func(state string) {
		t.Helper()
		if repeatErr := transport.Publish(t.Context(), "jobs", second, 0); !errors.Is(repeatErr, staffetta.ErrDuplicateMessage) {
			t.Errorf("Publish of a repeated ID while %s = %v, want ErrDuplicateMessage", state, repeatErr)
		}
	}
	if callErr := transport.Publish(t.Context(), "jobs", first, 0); callErr != nil {
		t.Fatalf("Publish: %v", callErr)
	}
	publishRepeated("waiting")
	delivery, err := transport.Receive(t.Context(), "jobs", time.Minute)
	if err != nil || string(delivery.Envelope.Payload) != `"first"` {
		t.Fatalf("Receive = %v, %v; want the first message", delivery.Envelope, err)
	}
	publishRepeated("leased")
	if callErr := transport.DeadLetter(t.Context(), delivery.Lease, staffetta.ReasonPermanent); callErr != nil {
		t.Fatalf("DeadLetter: %v", callErr)
	}
	publishRepeated("dead")
	if callErr := transport.ReplayDeadLetters("jobs", []uuid.UUID{first.ID}); callErr != nil {
		t.Fatalf("ReplayDeadLetters: %v", callErr)
	}
	delivery, err = transport.Receive(t.Context(), "jobs", time.Minute)
	if err != nil {
		t.Fatalf("Receive after replay: %v", err)
	}
	if callErr := transport.Ack(t.Context(), delivery.Lease); callErr != nil {
		t.Fatalf("Ack: %v", callErr)
	}
	// The limit of one shows that the count is right again.
	if callErr := transport.Publish(t.Context(), "jobs", second, 0); callErr != nil {
		t.Errorf("Publish after Ack = %v, want nil", callErr)
	}
}
