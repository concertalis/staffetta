package worker

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/memory"
)

// blockingTransport can make single calls fail or wait for their context.
type blockingTransport struct {
	staffetta.Transport
	extendErr  error
	blockRetry bool
}

func (b *blockingTransport) Retry(ctx context.Context, lease staffetta.Lease, delay time.Duration) error {
	if b.blockRetry {
		<-ctx.Done()
		return ctx.Err()
	}
	return b.Transport.Retry(ctx, lease, delay)
}

func (b *blockingTransport) Extend(ctx context.Context, lease staffetta.Lease, d time.Duration) (time.Time, error) {
	if b.extendErr != nil {
		return time.Time{}, b.extendErr
	}
	return b.Transport.Extend(ctx, lease, d)
}

func queuesBus(t *testing.T, queues []string, handler func(context.Context, job) (jobResult, error)) *staffetta.Bus {
	t.Helper()
	builder := staffetta.NewBuilder()
	for _, queue := range queues {
		builder.Register(staffetta.Command[job, jobResult](queue+".run", 1).OnQueue(queue), handler)
	}
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return bus
}

func publishTo(t *testing.T, tr staffetta.Transport, queue, label string) {
	t.Helper()
	envelope, err := staffetta.NewEnvelope(staffetta.Command[job, jobResult](queue+".run", 1), job{Label: label}, staffetta.EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	if err := tr.Publish(t.Context(), queue, envelope, 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func TestIdleQueuesDoNotHoldSlots(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		queues      []string
		concurrency int
		limit       time.Duration
	}{
		{[]string{"busy"}, 1, 1100 * time.Millisecond},
		{[]string{"busy", "idle"}, 1, 1400 * time.Millisecond},
		{[]string{"busy", "idle"}, 2, 800 * time.Millisecond},
		{[]string{"busy", "idle", "empty", "quiet"}, 4, 500 * time.Millisecond},
		{[]string{"idle", "empty", "quiet", "busy"}, 1, 1600 * time.Millisecond},
	} {
		t.Run(fmt.Sprintf("%d queues, %d slots", len(testCase.queues), testCase.concurrency), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				const messages = 100
				var running, peak, handled atomic.Int32
				transport := memory.New(memory.Options{})
				bus := queuesBus(t, testCase.queues, func(context.Context, job) (jobResult, error) {
					now := running.Add(1)
					for old := peak.Load(); now > old && !peak.CompareAndSwap(old, now); old = peak.Load() {
					}
					time.Sleep(10 * time.Millisecond)
					running.Add(-1)
					handled.Add(1)
					return jobResult{OK: true}, nil
				})
				for index := range messages {
					publishTo(t, transport, "busy", strconv.Itoa(index))
				}
				w, err := New("mail", bus, transport, Options{Queues: testCase.queues, Concurrency: testCase.concurrency})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				start := time.Now()
				done := startWorker(t, w, ctx)
				for handled.Load() < messages {
					time.Sleep(time.Millisecond)
				}
				if took := time.Since(start); took > testCase.limit {
					t.Errorf("%d messages took %s, want at most %s", messages, took, testCase.limit)
				}
				if got := int(peak.Load()); got != testCase.concurrency {
					t.Errorf("most handlers at once = %d, want %d", got, testCase.concurrency)
				}
				if err := stopWorker(t, done, cancel); err != nil {
					t.Errorf("Run = %v", err)
				}
			})
		})
	}
}

func TestQuietQueueIsServedWhileAnotherIsFull(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		arrived := make(chan struct{})
		bus := queuesBus(t, []string{"busy", "idle"}, func(_ context.Context, input job) (jobResult, error) {
			if input.Label == "quiet" {
				close(arrived)
				return jobResult{OK: true}, nil
			}
			time.Sleep(10 * time.Millisecond)
			return jobResult{OK: true}, nil
		})
		for index := range 1000 {
			publishTo(t, transport, "busy", strconv.Itoa(index))
		}
		w, err := New("mail", bus, transport, Options{Queues: []string{"busy", "idle"}})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		time.Sleep(2 * time.Second)
		publishTo(t, transport, "idle", "quiet")
		select {
		case <-arrived:
		case <-time.After(time.Second):
			t.Error("the quiet queue's message waited more than a second behind a full queue")
		}
		if err := stopWorker(t, done, cancel); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
}

func TestForcedShutdown(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		result     error
		name       string
		want       Outcome
		wantCounts memory.Counts
		blockRetry bool
	}{
		{name: "handler stops with an error", result: context.Canceled, wantCounts: memory.Counts{Waiting: 1}, want: OutcomeReleased},
		{name: "handler finishes its work", want: OutcomeAck},
		{name: "transport blocks", result: context.Canceled, blockRetry: true, wantCounts: memory.Counts{Leased: 1}, want: OutcomeLeaseLost},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				mem := memory.New(memory.Options{})
				var returned atomic.Bool
				bus := queuesBus(t, []string{"jobs"}, func(ctx context.Context, _ job) (jobResult, error) {
					<-ctx.Done()
					time.Sleep(100 * time.Millisecond)
					returned.Store(true)
					return jobResult{}, testCase.result
				})
				publishTo(t, mem, "jobs", "x")
				observations := make(chan Observation, 4)
				w, err := New("mail", bus, &blockingTransport{Transport: mem, blockRetry: testCase.blockRetry}, Options{
					Queues:          []string{"jobs"},
					ShutdownTimeout: time.Second,
					Observe:         func(observation Observation) { observations <- observation },
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				done := startWorker(t, w, ctx)
				synctest.Wait()
				cancel()
				select {
				case runErr := <-done:
					if runErr != nil {
						t.Errorf("Run = %v, want nil because the handler returned", runErr)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("Run did not return")
				}
				if !returned.Load() {
					t.Error("Run returned before the handler")
				}
				if counts, err := mem.Counts("jobs"); err != nil || counts != testCase.wantCounts {
					t.Errorf("Counts = %+v, %v; want %+v", counts, err, testCase.wantCounts)
				}
				if got := (<-observations).Outcome; got != testCase.want {
					t.Errorf("outcome = %s, want %s", got, testCase.want)
				}
			})
		})
	}
}

func TestFailingRenewalLosesTheLeaseInTime(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		mem := memory.New(memory.Options{})
		bus := queuesBus(t, []string{"jobs"}, func(ctx context.Context, _ job) (jobResult, error) {
			<-ctx.Done()
			return jobResult{}, ctx.Err()
		})
		publishTo(t, mem, "jobs", "x")
		transport := &blockingTransport{Transport: mem, extendErr: errors.New("network")}
		observations := make(chan Observation, 16)
		w, err := New("mail", bus, transport, Options{
			Queues:          []string{"jobs"},
			Lease:           30 * time.Second,
			MessageTimeout:  10 * time.Minute,
			ShutdownTimeout: 100 * time.Millisecond,
			Observe:         func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		observation := <-observations
		if observation.Outcome != OutcomeLeaseLost || observation.Duration != 30*time.Second {
			t.Errorf("observed %s after %s, want lease_lost after 30s", observation.Outcome, observation.Duration)
		}
		if err := stopWorker(t, done, cancel); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
}

func TestCloseDuringShutdownReturnsErrClosed(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		release := make(chan struct{})
		bus := queuesBus(t, []string{"jobs"}, func(context.Context, job) (jobResult, error) {
			<-release
			return jobResult{OK: true}, nil
		})
		publishTo(t, transport, "jobs", "x")
		w, err := New("mail", bus, transport, Options{Queues: []string{"jobs"}})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, ctx)
		synctest.Wait()
		cancel()
		synctest.Wait()
		_ = transport.Close()
		close(release)
		if err := <-done; !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("Run = %v, want ErrClosed because the message could not be acked", err)
		}
	})
}

func TestPanicErrorHidesItsValueForEveryVerb(t *testing.T) {
	t.Parallel()

	err := &PanicError{Value: "MARKER"}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%d", "%x"} {
		if text := fmt.Sprintf(verb, err); strings.Contains(text, "MARKER") || !strings.Contains(text, "panicked") {
			t.Errorf("%s prints %q", verb, text)
		}
	}
}
