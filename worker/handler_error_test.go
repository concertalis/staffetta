package worker

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/memory"
)

func TestHandlerSentinelErrorsAreRetried(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"command", "event"} {
		for name, sentinel := range map[string]error{
			"decode":           staffetta.ErrDecode,
			"invalid envelope": staffetta.ErrInvalidEnvelope,
		} {
			for _, wrap := range []bool{false, true} {
				label := fmt.Sprintf("%s %s wrapped=%v", kind, name, wrap)
				t.Run(label, func(t *testing.T) {
					t.Parallel()
					synctest.Test(t, func(t *testing.T) {
						transport := memory.New(memory.Options{})
						failure := sentinel
						if wrap {
							failure = fmt.Errorf("handler context: %w", sentinel)
						}
						var calls atomic.Int32
						builder := staffetta.NewBuilder()
						var envelope staffetta.Envelope
						var err error
						if kind == "command" {
							contract := staffetta.Command[job, jobResult]("jobs.run", 1).OnQueue("jobs")
							builder.Register(contract, func(context.Context, job) (jobResult, error) {
								calls.Add(1)
								return jobResult{}, failure
							})
							envelope, err = staffetta.NewEnvelope(contract, job{Label: "x"}, staffetta.DefaultEnvelopeOptions())
						} else {
							event := staffetta.Event[job]("jobs.done", 1).OnQueue("jobs")
							builder.Subscribe(event, func(context.Context, job) error {
								calls.Add(1)
								return failure
							})
							envelope, err = staffetta.NewEventEnvelope(event, job{Label: "x"}, staffetta.DefaultEnvelopeOptions())
						}
						if err != nil {
							t.Fatalf("new envelope: %v", err)
						}
						bus, err := builder.Build()
						if err != nil {
							t.Fatalf("Build: %v", err)
						}
						if publishErr := transport.Publish(t.Context(), "jobs", envelope, 0); publishErr != nil {
							t.Fatalf("Publish: %v", publishErr)
						}
						observations := make(chan Observation, 8)
						w, err := New("mail", bus, transport, Options{
							Queues:      []string{"jobs"},
							MaxAttempts: 3,
							RetryBase:   time.Nanosecond,
							RetryMax:    time.Nanosecond,
							Observe:     func(observation Observation) { observations <- observation },
						})
						if err != nil {
							t.Fatalf("New: %v", err)
						}
						ctx, cancel := context.WithCancel(t.Context())
						done := startWorker(t, w, ctx)
						outcomes := make([]Outcome, 0, 3)
						for range 3 {
							observation := <-observations
							outcomes = append(outcomes, observation.Outcome)
							if !errors.Is(observation.Err, sentinel) {
								t.Errorf("observation error = %v, want sentinel %v reachable", observation.Err, sentinel)
							}
							if observation.Outcome == OutcomeDeadLetter && observation.Reason != staffetta.ReasonAttempts {
								t.Errorf("dead-letter reason = %q, want %q", observation.Reason, staffetta.ReasonAttempts)
							}
						}
						if fmt.Sprint(outcomes) != fmt.Sprint([]Outcome{OutcomeRetry, OutcomeRetry, OutcomeDeadLetter}) {
							t.Errorf("outcomes = %v, want retry, retry, dead letter", outcomes)
						}
						if got := calls.Load(); got != 3 {
							t.Errorf("handler calls = %d, want 3", got)
						}
						if err := stopWorker(t, done, cancel); err != nil {
							t.Errorf("Run = %v", err)
						}
					})
				})
			}
		}
	}
}

func TestHandlerPermanentAroundSentinelDeadLettersAtOnce(t *testing.T) {
	t.Parallel()

	for name, sentinel := range map[string]error{
		"decode":           staffetta.ErrDecode,
		"invalid envelope": staffetta.ErrInvalidEnvelope,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				transport := memory.New(memory.Options{})
				contract := staffetta.Command[job, jobResult]("jobs.run", 1).OnQueue("jobs")
				envelope, err := staffetta.NewEnvelope(contract, job{Label: "x"}, staffetta.DefaultEnvelopeOptions())
				if err != nil {
					t.Fatalf("NewEnvelope: %v", err)
				}
				var calls atomic.Int32
				builder := staffetta.NewBuilder()
				builder.Register(contract, func(context.Context, job) (jobResult, error) {
					calls.Add(1)
					return jobResult{}, staffetta.Permanent(sentinel)
				})
				bus, err := builder.Build()
				if err != nil {
					t.Fatalf("Build: %v", err)
				}
				if publishErr := transport.Publish(t.Context(), "jobs", envelope, 0); publishErr != nil {
					t.Fatalf("Publish: %v", publishErr)
				}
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
				if observation.Outcome != OutcomeDeadLetter || observation.Reason != staffetta.ReasonPermanent {
					t.Errorf("observation = %+v, want dead letter with permanent reason", observation)
				}
				if !errors.Is(observation.Err, sentinel) {
					t.Errorf("observation error = %v, want sentinel reachable", observation.Err)
				}
				if got := calls.Load(); got != 1 {
					t.Errorf("handler calls = %d, want 1", got)
				}
				if err := stopWorker(t, done, cancel); err != nil {
					t.Errorf("Run = %v", err)
				}
			})
		})
	}
}

func TestHandlerNestedProcessErrorIsRetried(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		contract := staffetta.Command[job, jobResult]("jobs.run", 1).OnQueue("jobs")
		outer, err := staffetta.NewEnvelope(contract, job{Label: "outer"}, staffetta.DefaultEnvelopeOptions())
		if err != nil {
			t.Fatalf("NewEnvelope outer: %v", err)
		}
		broken, err := staffetta.NewEnvelope(contract, job{Label: "broken"}, staffetta.DefaultEnvelopeOptions())
		if err != nil {
			t.Fatalf("NewEnvelope broken: %v", err)
		}
		broken.Payload = []byte("{")
		var bus *staffetta.Bus
		innerErrors := make(chan error, 4)
		var calls atomic.Int32
		builder := staffetta.NewBuilder()
		builder.Register(contract, func(ctx context.Context, _ job) (jobResult, error) {
			calls.Add(1)
			nestedErr := bus.Process(ctx, broken, nil)
			innerErrors <- nestedErr
			return jobResult{}, nestedErr
		})
		bus, err = builder.Build()
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		if publishErr := transport.Publish(t.Context(), "jobs", outer, 0); publishErr != nil {
			t.Fatalf("Publish: %v", publishErr)
		}
		observations := make(chan Observation, 8)
		w, err := New("mail", bus, transport, Options{
			Queues:      []string{"jobs"},
			MaxAttempts: 3,
			RetryBase:   time.Nanosecond,
			RetryMax:    time.Nanosecond,
			Observe:     func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		outcomes := make([]Outcome, 0, 3)
		for range 3 {
			observation := <-observations
			innerErr := <-innerErrors
			outcomes = append(outcomes, observation.Outcome)
			if !errors.Is(observation.Err, staffetta.ErrDecode) {
				t.Errorf("observation error = %v, want ErrDecode reachable", observation.Err)
			}
			if observation.Err.Error() != innerErr.Error() {
				t.Errorf("observation error text = %q, want %q", observation.Err.Error(), innerErr.Error())
			}
			if observation.Outcome == OutcomeDeadLetter && observation.Reason != staffetta.ReasonAttempts {
				t.Errorf("dead-letter reason = %q, want %q", observation.Reason, staffetta.ReasonAttempts)
			}
		}
		if fmt.Sprint(outcomes) != fmt.Sprint([]Outcome{OutcomeRetry, OutcomeRetry, OutcomeDeadLetter}) {
			t.Errorf("outcomes = %v, want retry, retry, dead letter", outcomes)
		}
		if got := calls.Load(); got != 3 {
			t.Errorf("handler calls = %d, want 3", got)
		}
		if err := stopWorker(t, done, cancel); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
}

type handlerCodedError struct {
	code int
}

func (e *handlerCodedError) Error() string {
	return fmt.Sprintf("handler failed with code %d", e.code)
}

func TestHandlerErrorKeepsTypeAndTextInObservation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		contract := staffetta.Command[job, jobResult]("jobs.run", 1).OnQueue("jobs")
		envelope, err := staffetta.NewEnvelope(contract, job{Label: "x"}, staffetta.DefaultEnvelopeOptions())
		if err != nil {
			t.Fatalf("NewEnvelope: %v", err)
		}
		builder := staffetta.NewBuilder()
		wantText := "wrapped context: handler failed with code 7"
		builder.Register(contract, func(context.Context, job) (jobResult, error) {
			return jobResult{}, fmt.Errorf("wrapped context: %w", &handlerCodedError{code: 7})
		})
		bus, err := builder.Build()
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		if publishErr := transport.Publish(t.Context(), "jobs", envelope, 0); publishErr != nil {
			t.Fatalf("Publish: %v", publishErr)
		}
		observations := make(chan Observation, 1)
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
		observation := <-observations
		if observation.Err.Error() != wantText {
			t.Errorf("observation error text = %q, want %q", observation.Err.Error(), wantText)
		}
		var coded *handlerCodedError
		if !errors.As(observation.Err, &coded) || coded.code != 7 {
			t.Errorf("errors.As = %v, want handlerCodedError with code 7", observation.Err)
		}
		if err := stopWorker(t, done, cancel); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
}

func TestRealDecodeFailureIsDeadLetteredAfterOneDelivery(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		contract := staffetta.Command[job, jobResult]("jobs.run", 1).OnQueue("jobs")
		envelope, err := staffetta.NewEnvelope(contract, job{Label: "x"}, staffetta.DefaultEnvelopeOptions())
		if err != nil {
			t.Fatalf("NewEnvelope: %v", err)
		}
		envelope.Payload = []byte("{")
		if publishErr := transport.Publish(t.Context(), "jobs", envelope, 0); publishErr != nil {
			t.Fatalf("Publish: %v", publishErr)
		}
		var calls atomic.Int32
		builder := staffetta.NewBuilder()
		builder.Register(contract, func(context.Context, job) (jobResult, error) {
			calls.Add(1)
			return jobResult{}, nil
		})
		bus, err := builder.Build()
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		observations := make(chan Observation, 4)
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
		if observation.Outcome != OutcomeDeadLetter || observation.Reason != staffetta.ReasonDecode {
			t.Errorf("observation = %+v, want dead letter with decode reason", observation)
		}
		if !errors.Is(observation.Err, staffetta.ErrDecode) {
			t.Errorf("observation error = %v, want ErrDecode reachable", observation.Err)
		}
		if calls.Load() != 0 {
			t.Errorf("handler calls = %d, want 0", calls.Load())
		}
		letters, err := transport.DeadLetters("jobs")
		if err != nil || len(letters) != 1 || letters[0].Reason != staffetta.ReasonDecode || letters[0].Attempt != 1 {
			t.Errorf("DeadLetters = %+v, %v", letters, err)
		}
		if err := stopWorker(t, done, cancel); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
}

type convertedJob struct{ Label string }

func TestConverterFailureIsDeadLetteredAsDecode(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		oldContract := staffetta.Command[job, jobResult]("jobs.run", 1)
		envelope, err := staffetta.NewEnvelope(oldContract, job{Label: "x"}, staffetta.DefaultEnvelopeOptions())
		if err != nil {
			t.Fatalf("NewEnvelope: %v", err)
		}
		if publishErr := transport.Publish(t.Context(), "jobs", envelope, 0); publishErr != nil {
			t.Fatalf("Publish: %v", publishErr)
		}
		newContract := staffetta.Command[convertedJob, jobResult]("jobs.run", 2).OnQueue("jobs")
		builder := staffetta.NewBuilder()
		builder.Upcast("jobs.run", 1, func(job) (convertedJob, error) {
			return convertedJob{}, errors.New("cannot convert")
		})
		var calls atomic.Int32
		builder.Register(newContract, func(context.Context, convertedJob) (jobResult, error) {
			calls.Add(1)
			return jobResult{}, nil
		})
		bus, err := builder.Build()
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		observations := make(chan Observation, 4)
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
		if observation.Outcome != OutcomeDeadLetter || observation.Reason != staffetta.ReasonDecode || !errors.Is(observation.Err, staffetta.ErrDecode) {
			t.Errorf("observation = %+v, want dead letter with decode reason", observation)
		}
		if calls.Load() != 0 {
			t.Errorf("handler calls = %d, want 0", calls.Load())
		}
		if err := stopWorker(t, done, cancel); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
}
