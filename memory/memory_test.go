package memory_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/conformance"
	"github.com/concertalis/staffetta/memory"
)

func newEnvelope(id uuid.UUID, name, payload string) staffetta.Envelope {
	return staffetta.Envelope{
		ID:            id,
		Name:          name,
		Version:       1,
		CorrelationID: id,
		CreatedAt:     time.Now().UTC(),
		ContentType:   "application/json",
		Headers:       map[string]string{"tenant": "acme"},
		Payload:       []byte(payload),
	}
}

func TestMemoryPassesConformance(t *testing.T) {
	t.Parallel()

	conformance.Run(t, func() staffetta.Transport {
		return memory.New(memory.Options{MaxMessages: 100})
	}, conformance.Synctest{})
}

func TestMemoryCopiesMessagesAndEnforcesPayloadLimit(t *testing.T) {
	t.Parallel()

	transport := memory.New(memory.Options{MaxPayloadBytes: 16})
	if caps := transport.Capabilities(); caps.Durable || !caps.LeaseExtension || !caps.DelayedDelivery || caps.MaxPayloadBytes != 16 {
		t.Errorf("Capabilities = %+v", caps)
	}
	oversized := newEnvelope(uuid.New(), "jobs.run", strings.Repeat("x", 17))
	if err := transport.Publish(t.Context(), "jobs", oversized, 0); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Errorf("Publish oversized = %v, want a payload limit error", err)
	}
	invalid := newEnvelope(uuid.New(), "Bad", "{}")
	if err := transport.Publish(t.Context(), "jobs", invalid, 0); err == nil {
		t.Error("Publish invalid envelope returned nil")
	}
	id := uuid.New()
	original := newEnvelope(id, "jobs.run", `{"value":1}`)
	original.Headers["tenant"] = "before"
	if err := transport.Publish(t.Context(), "jobs", original, 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	original.Payload[0] = 'X'
	original.Headers["tenant"] = "after"
	delivery, receiveErr := transport.Receive(t.Context(), "jobs", time.Minute)
	if receiveErr != nil {
		t.Fatalf("Receive: %v", receiveErr)
	}
	if string(delivery.Envelope.Payload) != `{"value":1}` || delivery.Envelope.Headers["tenant"] != "before" {
		t.Errorf("stored message changed: %s %+v", delivery.Envelope.Payload, delivery.Envelope.Headers)
	}
	if delivery.Queue != "jobs" || delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 {
		t.Errorf("Delivery = %+v", delivery)
	}
	delivery.Envelope.Payload[0] = 'Y'
	delivery.Envelope.Headers["tenant"] = "delivered"
	if err := transport.Retry(t.Context(), delivery.Lease, 0); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	again, againErr := transport.Receive(t.Context(), "jobs", time.Minute)
	if againErr != nil {
		t.Fatalf("Receive again: %v", againErr)
	}
	if string(again.Envelope.Payload) != `{"value":1}` || again.Envelope.Headers["tenant"] != "before" || again.Envelope.Attempt != 2 {
		t.Errorf("redelivered message changed: %s %+v attempt %d", again.Envelope.Payload, again.Envelope.Headers, again.Envelope.Attempt)
	}
	if err := transport.Ack(t.Context(), again.Lease); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

func TestMemoryQueueFullCountsEveryState(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{MaxMessages: 3})
		if err := transport.Publish(t.Context(), "jobs", newEnvelope(uuid.New(), "jobs.run", "{}"), 0); err != nil {
			t.Fatalf("Publish 1: %v", err)
		}
		delivery, receiveErr := transport.Receive(t.Context(), "jobs", time.Minute)
		if receiveErr != nil {
			t.Fatalf("Receive: %v", receiveErr)
		}
		if err := transport.DeadLetter(t.Context(), delivery.Lease, staffetta.ReasonAttempts); err != nil {
			t.Fatalf("DeadLetter: %v", err)
		}
		if err := transport.Publish(t.Context(), "jobs", newEnvelope(uuid.New(), "jobs.run", "{}"), time.Hour); err != nil {
			t.Fatalf("Publish delayed: %v", err)
		}
		if err := transport.Publish(t.Context(), "jobs", newEnvelope(uuid.New(), "jobs.run", "{}"), 0); err != nil {
			t.Fatalf("Publish waiting: %v", err)
		}
		if err := transport.Publish(t.Context(), "jobs", newEnvelope(uuid.New(), "jobs.run", "{}"), 0); !errors.Is(err, staffetta.ErrQueueFull) {
			t.Errorf("Publish when full = %v, want ErrQueueFull", err)
		}
		counts, countErr := transport.Counts("jobs")
		if countErr != nil {
			t.Fatalf("Counts: %v", countErr)
		}
		if counts != (memory.Counts{Waiting: 1, Delayed: 1, Dead: 1}) {
			t.Errorf("Counts = %+v", counts)
		}
		waiting, waitingErr := transport.Receive(t.Context(), "jobs", time.Minute)
		if waitingErr != nil {
			t.Fatalf("Receive waiting: %v", waitingErr)
		}
		if err := transport.Ack(t.Context(), waiting.Lease); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		if err := transport.Publish(t.Context(), "jobs", newEnvelope(uuid.New(), "jobs.run", "{}"), 0); err != nil {
			t.Errorf("Publish after Ack freed a slot: %v", err)
		}
	})
}

func TestMemoryDeadLettersListCountsAndReplay(t *testing.T) {
	t.Parallel()

	transport := memory.New(memory.Options{})
	id := uuid.New()
	marker := "DEAD-LETTER-MARKER"
	if err := transport.Publish(t.Context(), "jobs", newEnvelope(id, "jobs.run", `{"Name":"`+marker+`"}`), 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	first, firstErr := transport.Receive(t.Context(), "jobs", time.Minute)
	if firstErr != nil {
		t.Fatalf("Receive first: %v", firstErr)
	}
	if err := transport.Retry(t.Context(), staffetta.Lease{Token: "unknown"}, 0); !errors.Is(err, staffetta.ErrLeaseLost) {
		t.Errorf("Retry unknown lease = %v, want ErrLeaseLost", err)
	}
	if err := transport.Retry(t.Context(), first.Lease, 0); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	delivery, receiveErr := transport.Receive(t.Context(), "jobs", time.Minute)
	if receiveErr != nil {
		t.Fatalf("Receive: %v", receiveErr)
	}
	if err := transport.DeadLetter(t.Context(), delivery.Lease, staffetta.ReasonAttempts); err != nil {
		t.Fatalf("DeadLetter: %v", err)
	}
	dead, deadErr := transport.DeadLetters("jobs")
	if deadErr != nil {
		t.Fatalf("DeadLetters: %v", deadErr)
	}
	if len(dead) != 1 {
		t.Fatalf("DeadLetters = %+v, want one", dead)
	}
	letter := dead[0]
	if letter.ID != id || letter.Name != "jobs.run" || letter.Version != 1 || letter.Attempt != 2 || letter.Reason != staffetta.ReasonAttempts || letter.Time.IsZero() {
		t.Errorf("DeadLetter = %+v", letter)
	}
	if text := fmt.Sprintf("%+v", dead); strings.Contains(text, marker) {
		t.Errorf("DeadLetters leaks the payload: %s", text)
	}
	if err := transport.ReplayDeadLetters("jobs", nil); err == nil {
		t.Error("ReplayDeadLetters with no IDs returned nil")
	}
	if err := transport.ReplayDeadLetters("jobs", []uuid.UUID{uuid.New()}); err == nil {
		t.Error("ReplayDeadLetters with an unknown ID returned nil")
	}
	if err := transport.ReplayDeadLetters("jobs", []uuid.UUID{id}); err != nil {
		t.Fatalf("ReplayDeadLetters: %v", err)
	}
	if dead, err := transport.DeadLetters("jobs"); err != nil || len(dead) != 0 {
		t.Errorf("DeadLetters after replay = %+v, %v", dead, err)
	}
	replayed, replayErr := transport.Receive(t.Context(), "jobs", time.Minute)
	if replayErr != nil {
		t.Fatalf("Receive replayed: %v", replayErr)
	}
	if replayed.Envelope.ID != id || replayed.Envelope.Attempt != 1 || !strings.Contains(string(replayed.Envelope.Payload), marker) {
		t.Errorf("replayed envelope = %+v", replayed.Envelope)
	}
	if err := transport.Ack(t.Context(), replayed.Lease); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

func TestMemoryCloseWakesReceiversAndRefusesEveryCall(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		errs := make(chan error, 2)
		for range 2 {
			go func() {
				_, err := transport.Receive(t.Context(), "jobs", time.Minute)
				errs <- err
			}()
		}
		synctest.Wait()
		if err := transport.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		for range 2 {
			if err := <-errs; !errors.Is(err, staffetta.ErrClosed) {
				t.Errorf("Receive after Close = %v, want ErrClosed", err)
			}
		}
		if err := transport.Close(); err != nil {
			t.Errorf("second Close = %v", err)
		}
		lease := staffetta.Lease{Token: "lease"}
		if err := transport.Publish(t.Context(), "jobs", newEnvelope(uuid.New(), "jobs.run", "{}"), 0); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("Publish after Close = %v", err)
		}
		if _, err := transport.Receive(t.Context(), "jobs", time.Minute); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("Receive after Close = %v", err)
		}
		if _, err := transport.Extend(t.Context(), lease, time.Second); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("Extend after Close = %v", err)
		}
		if err := transport.Ack(t.Context(), lease); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("Ack after Close = %v", err)
		}
		if err := transport.Retry(t.Context(), lease, 0); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("Retry after Close = %v", err)
		}
		if err := transport.DeadLetter(t.Context(), lease, staffetta.ReasonAttempts); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("DeadLetter after Close = %v", err)
		}
		if _, err := transport.DeadLetters("jobs"); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("DeadLetters after Close = %v", err)
		}
		if _, err := transport.Counts("jobs"); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("Counts after Close = %v", err)
		}
		if err := transport.ReplayDeadLetters("jobs", []uuid.UUID{uuid.New()}); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("ReplayDeadLetters after Close = %v", err)
		}
	})
}

func TestMemoryReceiveCancellationDoesNotConsume(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		if _, err := transport.Receive(ctx, "jobs", time.Minute); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Receive timeout = %v, want DeadlineExceeded", err)
		}
		cancelled, stop := context.WithCancel(t.Context())
		stop()
		if _, err := transport.Receive(cancelled, "jobs", time.Minute); !errors.Is(err, context.Canceled) {
			t.Errorf("Receive cancelled = %v, want Canceled", err)
		}
		id := uuid.New()
		if err := transport.Publish(t.Context(), "jobs", newEnvelope(id, "jobs.run", "{}"), 0); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		delivery, err := transport.Receive(t.Context(), "jobs", time.Minute)
		if err != nil || delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 {
			t.Errorf("Receive after cancellation = %+v, %v", delivery, err)
		}
	})
}
