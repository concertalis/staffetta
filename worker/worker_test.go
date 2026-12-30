package worker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/memory"
)

type job struct {
	Label string
}

type jobResult struct {
	OK bool
}

func jobCommand(queue string) staffetta.Contract[job, jobResult] {
	return staffetta.Command[job, jobResult]("jobs.run", 1).OnQueue(queue)
}

func jobEnvelope(t *testing.T, queue, label string) staffetta.Envelope {
	t.Helper()
	envelope, err := staffetta.NewEnvelope(jobCommand(queue), job{Label: label}, staffetta.DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	return envelope
}

func publishJob(t *testing.T, tr staffetta.Transport, queue, label string) {
	t.Helper()
	if err := tr.Publish(t.Context(), queue, jobEnvelope(t, queue, label), 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func jobBus(t *testing.T, queue string, handler func(context.Context, job) (jobResult, error)) *staffetta.Bus {
	t.Helper()
	builder := staffetta.NewBuilder()
	builder.Register(jobCommand(queue), handler)
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return bus
}

func startWorker(t *testing.T, w *Worker, ctx context.Context) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	return done
}

func stopWorker(t *testing.T, done <-chan error, cancel context.CancelFunc) error {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
		return nil
	}
}

func TestNewValidatesAndDescriptorCopiesQueues(t *testing.T) {
	t.Parallel()

	bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
		return jobResult{OK: true}, nil
	})
	transport := memory.New(memory.Options{})
	valid := func() Options { return Options{Queues: []string{"jobs"}} }

	cases := map[string]struct {
		name string
		bus  *staffetta.Bus
		tr   staffetta.Transport
		opts Options
	}{
		"missing name":         {"", bus, transport, valid()},
		"invalid name":         {"Bad", bus, transport, valid()},
		"empty queues":         {"mail", bus, transport, Options{}},
		"no handler on queue":  {"mail", bus, transport, Options{Queues: []string{"other"}}},
		"duplicate queue":      {"mail", bus, transport, Options{Queues: []string{"jobs", "jobs"}}},
		"invalid queue":        {"mail", bus, transport, Options{Queues: []string{"Bad"}}},
		"nil bus":              {"mail", nil, transport, valid()},
		"nil transport":        {"mail", bus, nil, valid()},
		"negative concurrency": {"mail", bus, transport, Options{Queues: []string{"jobs"}, Concurrency: -1}},
		"negative attempts":    {"mail", bus, transport, Options{Queues: []string{"jobs"}, MaxAttempts: -1}},
		"negative timeout":     {"mail", bus, transport, Options{Queues: []string{"jobs"}, MessageTimeout: -1}},
		"negative lease":       {"mail", bus, transport, Options{Queues: []string{"jobs"}, Lease: -1}},
		"negative shutdown":    {"mail", bus, transport, Options{Queues: []string{"jobs"}, ShutdownTimeout: -1}},
		"negative retry base":  {"mail", bus, transport, Options{Queues: []string{"jobs"}, RetryBase: -1}},
		"negative retry max":   {"mail", bus, transport, Options{Queues: []string{"jobs"}, RetryMax: -1}},
		"retry max below base": {"mail", bus, transport, Options{Queues: []string{"jobs"}, RetryBase: 2 * time.Second, RetryMax: time.Second}},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := New(testCase.name, testCase.bus, testCase.tr, testCase.opts); err == nil {
				t.Errorf("New(%s) returned nil error", name)
			}
		})
	}
	if _, err := New("Bad", bus, transport, Options{Queues: []string{"Bad"}}); err == nil ||
		!strings.Contains(err.Error(), "mail.worker_1") || !strings.Contains(err.Error(), "jobs.mail_1") {
		t.Errorf("New invalid worker and queue names = %v, want examples of both", err)
	}

	w, err := New("mail", bus, transport, Options{Queues: []string{"jobs"}})
	if err != nil {
		t.Fatalf("New valid: %v", err)
	}
	descriptor := w.Descriptor()
	if descriptor.Name != "mail" || len(descriptor.Queues) != 1 || descriptor.Queues[0] != "jobs" {
		t.Errorf("Descriptor = %+v", descriptor)
	}
	descriptor.Queues[0] = "changed"
	if again := w.Descriptor(); again.Queues[0] != "jobs" {
		t.Error("Descriptor returned the internal queue slice")
	}
}

func TestWorkerProcessesCommandAndObserves(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "hello")
		handled := make(chan job, 1)
		bus := jobBus(t, "jobs", func(_ context.Context, input job) (jobResult, error) {
			handled <- input
			return jobResult{OK: true}, nil
		})
		observations := make(chan Observation, 1)
		w, err := New("mail", bus, transport, Options{
			Queues:  []string{"jobs"},
			Observe: func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		select {
		case input := <-handled:
			if input.Label != "hello" {
				t.Errorf("handled %+v", input)
			}
		case <-time.After(time.Second):
			t.Fatal("handler was not called")
		}
		observation := <-observations
		if observation.Name != "jobs.run" || observation.Version != 1 || observation.Queue != "jobs" ||
			observation.Attempt != 1 || observation.Outcome != OutcomeAck || observation.Reason != "" ||
			observation.Err != nil || observation.MessageID == uuid.Nil() || observation.Duration < 0 {
			t.Errorf("Observation = %+v", observation)
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
		counts, err := transport.Counts("jobs")
		if err != nil || counts != (memory.Counts{}) {
			t.Errorf("Counts after ack = %+v, %v", counts, err)
		}
	})
}

func TestWorkerSecondRunIsAnError(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) { return jobResult{}, nil })
		w, err := New("mail", bus, transport, Options{Queues: []string{"jobs"}})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		synctest.Wait()
		if err := w.Run(t.Context()); err == nil {
			t.Error("second Run while running returned nil")
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("first Run = %v", runErr)
		}
		if err := w.Run(t.Context()); err == nil {
			t.Error("Run after stopping returned nil")
		}
	})
}

func TestWorkerObservationPanicDoesNotStopWorker(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		handled := make(chan string, 2)
		bus := jobBus(t, "jobs", func(_ context.Context, input job) (jobResult, error) {
			handled <- input.Label
			return jobResult{OK: true}, nil
		})
		w, err := New("mail", bus, transport, Options{
			Queues:  []string{"jobs"},
			Observe: func(Observation) { panic("observer failed") },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		publishJob(t, transport, "jobs", "one")
		publishJob(t, transport, "jobs", "two")
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		<-handled
		<-handled
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerRetriesThenDeadLetters(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "poison")
		handlerErr := errors.New("always fails")
		var calls atomic.Int32
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
			calls.Add(1)
			return jobResult{}, handlerErr
		})
		observations := make(chan Observation, 8)
		w, err := New("mail", bus, transport, Options{
			Queues:      []string{"jobs"},
			MaxAttempts: 3,
			RetryBase:   10 * time.Millisecond,
			RetryMax:    20 * time.Millisecond,
			Observe:     func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		var outcomes []Outcome
		for len(outcomes) < 3 {
			observation := <-observations
			outcomes = append(outcomes, observation.Outcome)
			if observation.Outcome != OutcomeDeadLetter {
				if !errors.Is(observation.Err, handlerErr) {
					t.Errorf("retry observation error = %v, want handler error", observation.Err)
				}
			}
			if observation.Outcome == OutcomeDeadLetter {
				if observation.Reason != staffetta.ReasonAttempts || observation.Attempt != 3 || !errors.Is(observation.Err, handlerErr) {
					t.Errorf("dead-letter observation = %+v", observation)
				}
			}
		}
		if fmt.Sprint(outcomes) != fmt.Sprint([]Outcome{OutcomeRetry, OutcomeRetry, OutcomeDeadLetter}) {
			t.Errorf("outcomes = %v", outcomes)
		}
		if calls.Load() != 3 {
			t.Errorf("handler calls = %d, want 3", calls.Load())
		}
		letters, err := transport.DeadLetters("jobs")
		if err != nil || len(letters) != 1 {
			t.Fatalf("DeadLetters = %+v, %v", letters, err)
		}
		letter := letters[0]
		if letter.Name != "jobs.run" || letter.Attempt != 3 || letter.Reason != staffetta.ReasonAttempts {
			t.Errorf("DeadLetter = %+v", letter)
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerPermanentGoesStraightToDeadLetter(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "permanent")
		cause := errors.New("bad request")
		var calls atomic.Int32
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
			calls.Add(1)
			return jobResult{}, staffetta.Permanent(cause)
		})
		observations := make(chan Observation, 1)
		w, err := New("mail", bus, transport, Options{
			Queues:      []string{"jobs"},
			MaxAttempts: 5,
			Observe:     func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		observation := <-observations
		if observation.Outcome != OutcomeDeadLetter || observation.Reason != staffetta.ReasonPermanent || !errors.Is(observation.Err, cause) {
			t.Errorf("Observation = %+v", observation)
		}
		if calls.Load() != 1 {
			t.Errorf("handler calls = %d, want 1", calls.Load())
		}
		letters, err := transport.DeadLetters("jobs")
		if err != nil || len(letters) != 1 || letters[0].Reason != staffetta.ReasonPermanent {
			t.Errorf("DeadLetters = %+v, %v", letters, err)
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerAttemptAboveLimitIsDeadLetteredWithoutHandler(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		envelope := jobEnvelope(t, "jobs", "too-many")
		envelope.Attempt = 5
		if err := transport.Publish(t.Context(), "jobs", envelope, 0); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		var calls atomic.Int32
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
			calls.Add(1)
			return jobResult{}, nil
		})
		observations := make(chan Observation, 1)
		w, err := New("mail", bus, transport, Options{
			Queues:      []string{"jobs"},
			MaxAttempts: 5,
			Observe:     func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		observation := <-observations
		if observation.Outcome != OutcomeDeadLetter || observation.Reason != staffetta.ReasonAttempts || observation.Attempt != 6 || observation.Err == nil {
			t.Errorf("Observation = %+v", observation)
		}
		if calls.Load() != 0 {
			t.Errorf("handler calls = %d, want 0", calls.Load())
		}
		letters, err := transport.DeadLetters("jobs")
		if err != nil || len(letters) != 1 || letters[0].Attempt != 6 || letters[0].Reason != staffetta.ReasonAttempts {
			t.Errorf("DeadLetters = %+v, %v", letters, err)
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerPanicIsMessageFailureAndFreesSlot(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const marker = "PANIC-SECRET-MARKER"
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "panic")
		publishJob(t, transport, "jobs", "ok")
		var okCalls atomic.Int32
		bus := jobBus(t, "jobs", func(_ context.Context, input job) (jobResult, error) {
			if input.Label == "panic" {
				panic(marker)
			}
			okCalls.Add(1)
			return jobResult{OK: true}, nil
		})
		observations := make(chan Observation, 2)
		w, err := New("mail", bus, transport, Options{
			Queues:      []string{"jobs"},
			MaxAttempts: 1,
			Observe:     func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		first := <-observations
		second := <-observations
		var panicObservation Observation
		for _, observation := range []Observation{first, second} {
			if observation.Outcome == OutcomeDeadLetter {
				panicObservation = observation
			}
		}
		if panicObservation.Outcome != OutcomeDeadLetter || panicObservation.Reason != staffetta.ReasonAttempts {
			t.Fatalf("panic observation = %+v", panicObservation)
		}
		var panicErr *PanicError
		if !errors.As(panicObservation.Err, &panicErr) || panicErr.Value != marker {
			t.Errorf("panic error = %v, want PanicError with value", panicObservation.Err)
		}
		if strings.Contains(panicObservation.Err.Error(), marker) {
			t.Errorf("panic error leaks value: %v", panicObservation.Err)
		}
		if okCalls.Load() != 1 {
			t.Errorf("ok handler calls = %d, want 1", okCalls.Load())
		}
		letters, err := transport.DeadLetters("jobs")
		if err != nil || len(letters) != 1 || strings.Contains(fmt.Sprintf("%+v", letters), marker) {
			t.Errorf("DeadLetters = %+v, %v", letters, err)
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerGoexitIsFailureAndFreesSlot(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "exit")
		publishJob(t, transport, "jobs", "ok")
		var okCalls atomic.Int32
		bus := jobBus(t, "jobs", func(_ context.Context, input job) (jobResult, error) {
			if input.Label == "exit" {
				runtime.Goexit()
			}
			okCalls.Add(1)
			return jobResult{OK: true}, nil
		})
		observations := make(chan Observation, 2)
		w, err := New("mail", bus, transport, Options{
			Queues:      []string{"jobs"},
			MaxAttempts: 1,
			Observe:     func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		<-observations
		<-observations
		if okCalls.Load() != 1 {
			t.Errorf("ok handler calls = %d, want 1 after Goexit", okCalls.Load())
		}
		letters, err := transport.DeadLetters("jobs")
		if err != nil || len(letters) != 1 || letters[0].Reason != staffetta.ReasonAttempts {
			t.Errorf("DeadLetters = %+v, %v", letters, err)
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestBackoffDelayBoundsAndNoOverflow(t *testing.T) {
	t.Parallel()

	base := time.Second
	maximum := time.Minute
	zero := func() float64 { return 0 }
	high := func() float64 { return 0.999999 }
	cases := []struct {
		name string
		want time.Duration
		in   int
	}{
		{name: "first", in: 1, want: time.Second},
		{name: "second", in: 2, want: 2 * time.Second},
		{name: "third", in: 3, want: 4 * time.Second},
		{name: "seven", in: 7, want: time.Minute},
		{name: "eight", in: 8, want: time.Minute},
		{name: "zero treated as first", in: 0, want: time.Second},
		{name: "negative treated as first", in: -5, want: time.Second},
	}
	for _, testCase := range cases {
		got := backoffDelay(testCase.in, base, maximum, zero)
		if got != testCase.want {
			t.Errorf("%s: backoffDelay(%d) = %s, want %s", testCase.name, testCase.in, got, testCase.want)
		}
		withJitter := backoffDelay(testCase.in, base, maximum, high)
		if withJitter < testCase.want || withJitter > testCase.want+testCase.want/4 {
			t.Errorf("%s: backoffDelay with jitter = %s, want within [%s, %s]", testCase.name, withJitter, testCase.want, testCase.want+testCase.want/4)
		}
	}
	for _, attempt := range []int{1000, math.MaxInt} {
		got := backoffDelay(attempt, base, maximum, zero)
		if got != maximum {
			t.Errorf("backoffDelay(%d) = %s, want %s", attempt, got, maximum)
		}
		jittered := backoffDelay(attempt, base, maximum, high)
		if jittered < maximum || jittered > maximum+maximum/4 {
			t.Errorf("backoffDelay(%d) with jitter = %s, want capped and finite", attempt, jittered)
		}
	}
}

func TestPermanentErrorMarker(t *testing.T) {
	t.Parallel()

	if staffetta.Permanent(nil) != nil {
		t.Error("Permanent(nil) is not nil")
	}
	if staffetta.IsPermanent(nil) || staffetta.IsPermanent(errors.New("plain")) {
		t.Error("plain error reported permanent")
	}
	cause := errors.New("MARKER")
	err := staffetta.Permanent(cause)
	if !staffetta.IsPermanent(err) || !errors.Is(err, cause) {
		t.Errorf("Permanent error did not keep the cause: %v", err)
	}
	if strings.Contains(err.Error(), "MARKER") {
		t.Errorf("Permanent error text leaks cause: %v", err)
	}
}
