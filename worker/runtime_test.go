package worker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/memory"
)

type wrappedTransport struct {
	staffetta.Transport
	ackFn    func(context.Context, staffetta.Lease) error
	extendFn func(context.Context, staffetta.Lease, time.Duration) (time.Time, error)
	ackCalls int
	mu       sync.Mutex
}

func (w *wrappedTransport) Ack(ctx context.Context, lease staffetta.Lease) error {
	w.mu.Lock()
	w.ackCalls++
	w.mu.Unlock()
	if w.ackFn != nil {
		return w.ackFn(ctx, lease)
	}
	return w.Transport.Ack(ctx, lease)
}

func (w *wrappedTransport) Extend(ctx context.Context, lease staffetta.Lease, d time.Duration) (time.Time, error) {
	if w.extendFn != nil {
		return w.extendFn(ctx, lease, d)
	}
	return w.Transport.Extend(ctx, lease, d)
}

func (w *wrappedTransport) ackCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ackCalls
}

type stubTransport struct {
	receive      func(context.Context, string, time.Duration) (staffetta.Delivery, error)
	receiveCalls []time.Time
	cap          staffetta.Capabilities
	mu           sync.Mutex
}

func (s *stubTransport) Publish(context.Context, string, staffetta.Envelope, time.Duration) error {
	return nil
}

func (s *stubTransport) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error) {
	s.mu.Lock()
	s.receiveCalls = append(s.receiveCalls, time.Now())
	receive := s.receive
	s.mu.Unlock()
	if receive != nil {
		return receive(ctx, queue, lease)
	}
	<-ctx.Done()
	return staffetta.Delivery{}, ctx.Err()
}

func (s *stubTransport) Extend(context.Context, staffetta.Lease, time.Duration) (time.Time, error) {
	return time.Time{}, nil
}
func (s *stubTransport) Ack(context.Context, staffetta.Lease) error { return nil }
func (s *stubTransport) Retry(context.Context, staffetta.Lease, time.Duration) error {
	return nil
}

func (s *stubTransport) DeadLetter(context.Context, staffetta.Lease, staffetta.Reason) error {
	return nil
}

func (s *stubTransport) Capabilities() staffetta.Capabilities {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cap
}
func (s *stubTransport) Close() error { return nil }

func (s *stubTransport) calls() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.receiveCalls...)
}

func TestWorkerShutdownLetsRunningHandlerFinishAndAck(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "slow")
		started := make(chan struct{})
		release := make(chan struct{})
		var ctxErr error
		bus := jobBus(t, "jobs", func(ctx context.Context, _ job) (jobResult, error) {
			close(started)
			<-release
			ctxErr = ctx.Err()
			return jobResult{OK: true}, nil
		})
		w, err := New("mail", bus, transport, Options{
			Queues:          []string{"jobs"},
			ShutdownTimeout: time.Second,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		<-started
		cancel()
		synctest.Wait()
		select {
		case runErr := <-done:
			t.Fatalf("Run returned before the handler finished: %v", runErr)
		default:
		}
		close(release)
		if runErr := <-done; runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
		if ctxErr != nil {
			t.Errorf("handler context was canceled during graceful shutdown: %v", ctxErr)
		}
		counts, err := transport.Counts("jobs")
		if err != nil || counts != (memory.Counts{}) {
			t.Errorf("Counts = %+v, %v; want the message acked", counts, err)
		}
	})
}

type claimAtShutdown struct {
	staffetta.Transport
	claimed chan struct{}
}

func (tr claimAtShutdown) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error) {
	delivery, err := tr.Transport.Receive(ctx, queue, lease)
	if err == nil {
		close(tr.claimed)
		<-ctx.Done()
	}
	return delivery, err
}

func TestWorkerShutdownRunsAlreadyClaimedJobOnItsOnlyAttempt(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		defer func() { _ = transport.Close() }()
		publishJob(t, transport, "jobs", "claimed")
		claimed := make(chan struct{})
		runCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		bus := jobBus(t, "jobs", func(ctx context.Context, input job) (jobResult, error) {
			calls++
			info, ok := staffetta.MessageInfoFrom(ctx)
			if input.Label != "claimed" || !ok || info.Attempt != 1 {
				t.Errorf("handler got job %q on attempt %d, want claimed job on attempt 1", input.Label, info.Attempt)
			}
			if runCtx.Err() != context.Canceled || ctx.Err() != nil {
				t.Errorf("run context = %v, handler context = %v; want shutdown with a live handler", runCtx.Err(), ctx.Err())
			}
			return jobResult{OK: true}, nil
		})
		w, err := New("mail", bus, claimAtShutdown{Transport: transport, claimed: claimed}, Options{
			Queues:          []string{"jobs"},
			MaxAttempts:     1,
			ShutdownTimeout: time.Second,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		done := startWorker(t, w, runCtx)
		<-claimed
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
		if calls != 1 {
			t.Errorf("handler calls = %d, want 1", calls)
		}
		if counts, err := transport.Counts("jobs"); err != nil || counts != (memory.Counts{}) {
			t.Errorf("Counts = %+v, %v; want the claimed message acked", counts, err)
		}
	})
}

func TestWorkerShutdownStuckHandlerGivesBackAndErrors(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "stuck")
		started := make(chan struct{})
		release := make(chan struct{})
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
			close(started)
			<-release
			return jobResult{OK: true}, nil
		})
		observations := make(chan Observation, 2)
		w, err := New("mail", bus, transport, Options{
			Queues:          []string{"jobs"},
			ShutdownTimeout: 100 * time.Millisecond,
			Observe:         func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		<-started
		cancel()
		var runErr error
		select {
		case runErr = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Run hung on a stuck handler")
		}
		if runErr == nil || !strings.Contains(runErr.Error(), "1") {
			t.Errorf("Run error = %v, want a count of still running handlers", runErr)
		}
		select {
		case observation := <-observations:
			if observation.Outcome != OutcomeReleased {
				t.Errorf("Observation = %+v, want OutcomeReleased", observation)
			}
		default:
			t.Error("forced shutdown did not observe OutcomeReleased")
		}
		counts, err := transport.Counts("jobs")
		if err != nil || counts.Waiting != 1 || counts.Dead != 0 {
			t.Errorf("Counts = %+v, %v; want the message given back waiting", counts, err)
		}
		close(release)
		synctest.Wait()
	})
}

func TestWorkerShutdownWithFullQueueTakesNothingNew(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		for index := range 10 {
			publishJob(t, transport, "jobs", fmt.Sprintf("job-%d", index))
		}
		started := make(chan struct{}, 2)
		release := make(chan struct{})
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
			started <- struct{}{}
			<-release
			return jobResult{OK: true}, nil
		})
		w, err := New("mail", bus, transport, Options{
			Queues:          []string{"jobs"},
			Concurrency:     2,
			ShutdownTimeout: time.Second,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		<-started
		<-started
		cancel()
		synctest.Wait()
		close(release)
		if runErr := <-done; runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
		if len(started) != 0 {
			t.Errorf("worker started another handler after shutdown: %d", len(started))
		}
		counts, err := transport.Counts("jobs")
		if err != nil || counts.Waiting != 8 || counts.Leased != 0 || counts.Dead != 0 {
			t.Errorf("Counts = %+v, %v; want 8 waiting", counts, err)
		}
	})
}

func TestWorkerTimeoutCancelsHandlerAndFreesSlot(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "timeout")
		publishJob(t, transport, "jobs", "ok")
		timeoutCanceled := make(chan error, 1)
		okHandled := make(chan struct{})
		bus := jobBus(t, "jobs", func(ctx context.Context, input job) (jobResult, error) {
			if input.Label == "timeout" {
				<-ctx.Done()
				timeoutCanceled <- ctx.Err()
				return jobResult{}, ctx.Err()
			}
			close(okHandled)
			return jobResult{OK: true}, nil
		})
		observations := make(chan Observation, 4)
		w, err := New("mail", bus, transport, Options{
			Queues:         []string{"jobs"},
			MaxAttempts:    1,
			MessageTimeout: 50 * time.Millisecond,
			Observe:        func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		<-okHandled
		if ctxErr := <-timeoutCanceled; ctxErr == nil {
			t.Error("timed-out handler context was not canceled")
		}
		var dead, ack bool
		for range 2 {
			observation := <-observations
			switch observation.Outcome {
			case OutcomeDeadLetter:
				dead = observation.Reason == staffetta.ReasonAttempts && observation.Err != nil
			case OutcomeAck:
				ack = observation.Err == nil
			default:
			}
		}
		if !dead || !ack {
			t.Errorf("observations dead=%v ack=%v, want both", dead, ack)
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerTimeoutStopsLeaseRenewalAndHoldsSlot(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "stuck")
		started := make(chan struct{})
		release := make(chan struct{})
		handledAfter := make(chan struct{})
		bus := jobBus(t, "jobs", func(ctx context.Context, input job) (jobResult, error) {
			if input.Label == "stuck" {
				close(started)
				<-release
				return jobResult{}, ctx.Err()
			}
			close(handledAfter)
			return jobResult{OK: true}, nil
		})
		w, err := New("mail", bus, transport, Options{
			Queues:          []string{"jobs"},
			MessageTimeout:  20 * time.Millisecond,
			Lease:           60 * time.Millisecond,
			MaxAttempts:     5,
			ShutdownTimeout: time.Second,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		<-started
		// The transport promises no order, so publish this one only now.
		publishJob(t, transport, "jobs", "after")
		time.Sleep(200 * time.Millisecond)
		counts, err := transport.Counts("jobs")
		if err != nil || counts.Leased != 0 {
			t.Errorf("Counts while handler stuck after timeout = %+v, %v; want lease no longer renewed", counts, err)
		}
		select {
		case <-handledAfter:
			t.Error("second message ran while the timed-out handler still held its slot")
		default:
		}
		close(release)
		select {
		case <-handledAfter:
		case <-time.After(time.Second):
			t.Fatal("second message did not run after the stuck handler returned")
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerQueuesDoNotStarveEachOther(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		busyContract := staffetta.Command[job, jobResult]("jobs.busy", 1).OnQueue("busy")
		singleContract := staffetta.Command[job, jobResult]("jobs.single", 1).OnQueue("one")
		var busyCount atomic.Int32
		singleDone := make(chan struct{})
		builder := staffetta.NewBuilder()
		builder.Register(busyContract, func(context.Context, job) (jobResult, error) {
			busyCount.Add(1)
			return jobResult{OK: true}, nil
		})
		builder.Register(singleContract, func(context.Context, job) (jobResult, error) {
			close(singleDone)
			return jobResult{OK: true}, nil
		})
		bus, err := builder.Build()
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		options := staffetta.DefaultEnvelopeOptions()
		for index := range 30 {
			envelope, busyErr := staffetta.NewEnvelope(busyContract, job{Label: fmt.Sprintf("busy-%d", index)}, options)
			if busyErr != nil {
				t.Fatalf("NewEnvelope busy: %v", busyErr)
			}
			if publishErr := transport.Publish(t.Context(), "busy", envelope, 0); publishErr != nil {
				t.Fatalf("Publish busy: %v", publishErr)
			}
		}
		single, err := staffetta.NewEnvelope(singleContract, job{Label: "single"}, options)
		if err != nil {
			t.Fatalf("NewEnvelope single: %v", err)
		}
		if publishErr := transport.Publish(t.Context(), "one", single, 0); publishErr != nil {
			t.Fatalf("Publish single: %v", publishErr)
		}
		w, err := New("mail", bus, transport, Options{
			Queues:      []string{"busy", "one"},
			Concurrency: 1,
			Lease:       time.Second,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		select {
		case <-singleDone:
		case <-time.After(time.Second):
			t.Fatal("single queue starved behind the full queue")
		}
		if got := busyCount.Load(); got >= 30 {
			t.Errorf("busy queue processed %d messages before the single one; starvation suspected", got)
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerCancellationBeforeRunStarts(t *testing.T) {
	t.Parallel()

	transport := &stubTransport{}
	bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) { return jobResult{}, nil })
	w, err := New("mail", bus, transport, Options{Queues: []string{"jobs"}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if runErr := w.Run(ctx); runErr != nil {
		t.Errorf("Run with already cancelled context = %v, want nil", runErr)
	}
	if calls := transport.calls(); len(calls) != 0 {
		t.Errorf("Receive called %d times before Run started", len(calls))
	}
}

func TestWorkerCancellationDuringReceive(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) { return jobResult{}, nil })
		w, err := New("mail", bus, transport, Options{Queues: []string{"jobs"}})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		synctest.Wait()
		cancel()
		if runErr := <-done; runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerCancellationDuringBackoffWait(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := &stubTransport{
			receive: func(ctx context.Context, _ string, _ time.Duration) (staffetta.Delivery, error) {
				if ctx.Err() != nil {
					return staffetta.Delivery{}, ctx.Err()
				}
				return staffetta.Delivery{}, errors.New("temporary receive failure")
			},
		}
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) { return jobResult{}, nil })
		w, err := New("mail", bus, transport, Options{Queues: []string{"jobs"}, RetryBase: time.Second, RetryMax: time.Minute})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		w.cfg.random = func() float64 { return 0 }
		runCtx, cancel := context.WithCancel(t.Context())
		start := time.Now()
		done := startWorker(t, w, runCtx)
		for len(transport.calls()) == 0 {
			synctest.Wait()
			if time.Since(start) > time.Second {
				t.Fatal("receive was not called")
			}
		}
		synctest.Wait()
		if calls := len(transport.calls()); calls != 1 {
			t.Fatalf("Receive called %d times during backoff, want 1", calls)
		}
		cancel()
		if runErr := <-done; runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
		if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
			t.Errorf("cancellation waited out the backoff: elapsed %s", elapsed)
		}
	})
}

func TestWorkerReceiveErrorsBackOffAndClosedReturnsErrClosed(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := &stubTransport{}
		transport.receive = func(context.Context, string, time.Duration) (staffetta.Delivery, error) {
			transport.mu.Lock()
			count := len(transport.receiveCalls)
			transport.mu.Unlock()
			if count >= 4 {
				return staffetta.Delivery{}, staffetta.ErrClosed
			}
			return staffetta.Delivery{}, errors.New("temporary receive failure")
		}
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) { return jobResult{}, nil })
		w, err := New("mail", bus, transport, Options{Queues: []string{"jobs"}, RetryBase: 10 * time.Millisecond, RetryMax: 40 * time.Millisecond})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		w.cfg.random = func() float64 { return 0 }
		runErr := w.Run(t.Context())
		if !errors.Is(runErr, staffetta.ErrClosed) {
			t.Errorf("Run = %v, want ErrClosed", runErr)
		}
		calls := transport.calls()
		if len(calls) != 4 {
			t.Fatalf("Receive calls = %d, want 4", len(calls))
		}
		wantGaps := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond}
		for index, want := range wantGaps {
			gap := calls[index+1].Sub(calls[index])
			if gap < want || gap > want+5*time.Millisecond {
				t.Errorf("gap %d = %s, want %s", index+1, gap, want)
			}
		}
	})
}

func TestWorkerAckFailureRetriesWithBackoff(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		mem := memory.New(memory.Options{})
		var ackAttempts atomic.Int32
		transport := &wrappedTransport{Transport: mem}
		transport.ackFn = func(ctx context.Context, lease staffetta.Lease) error {
			if ackAttempts.Add(1) < 3 {
				return errors.New("temporary ack failure")
			}
			return mem.Ack(ctx, lease)
		}
		publishJob(t, transport, "jobs", "ack")
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
			return jobResult{OK: true}, nil
		})
		observations := make(chan Observation, 1)
		w, err := New("mail", bus, transport, Options{
			Queues:    []string{"jobs"},
			RetryBase: 10 * time.Millisecond,
			RetryMax:  40 * time.Millisecond,
			Observe:   func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		w.cfg.random = func() float64 { return 0 }
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		observation := <-observations
		if observation.Outcome != OutcomeAck || observation.Duration < 30*time.Millisecond {
			t.Errorf("Observation = %+v, want ack after retries", observation)
		}
		if ackAttempts.Load() != 3 {
			t.Errorf("Ack attempts = %d, want 3", ackAttempts.Load())
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerRenewsLeaseWhileHandlerRuns(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		publishJob(t, transport, "jobs", "long")
		var calls atomic.Int32
		handled := make(chan struct{})
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
			if calls.Add(1) == 1 {
				time.Sleep(150 * time.Millisecond)
			}
			select {
			case <-handled:
			default:
				close(handled)
			}
			return jobResult{OK: true}, nil
		})
		observations := make(chan Observation, 4)
		newWorker := func(name string) *Worker {
			w, err := New(name, bus, transport, Options{
				Queues:          []string{"jobs"},
				Lease:           60 * time.Millisecond,
				MessageTimeout:  time.Second,
				ShutdownTimeout: time.Second,
				Observe:         func(observation Observation) { observations <- observation },
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			return w
		}
		first := newWorker("first")
		second := newWorker("second")
		ctx, cancel := context.WithCancel(t.Context())
		firstDone := startWorker(t, first, ctx)
		secondDone := startWorker(t, second, ctx)
		<-handled
		observation := <-observations
		if observation.Outcome != OutcomeAck {
			t.Fatalf("Observation = %+v, want ack", observation)
		}
		if firstErr := stopWorker(t, firstDone, cancel); firstErr != nil {
			t.Errorf("first Run = %v", firstErr)
		}
		select {
		case err := <-secondDone:
			if err != nil {
				t.Errorf("second Run = %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("second worker did not stop")
		}
		if calls.Load() != 1 {
			t.Errorf("handler calls = %d, want 1; lease renewal failed", calls.Load())
		}
	})
}

func TestWorkerLeasesLostCancelsHandlerAndSkipsAck(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		mem := memory.New(memory.Options{})
		transport := &wrappedTransport{
			Transport: mem,
			extendFn: func(context.Context, staffetta.Lease, time.Duration) (time.Time, error) {
				return time.Time{}, staffetta.ErrLeaseLost
			},
		}
		publishJob(t, transport, "jobs", "lost")
		started := make(chan struct{})
		canceled := make(chan error, 1)
		bus := jobBus(t, "jobs", func(ctx context.Context, _ job) (jobResult, error) {
			close(started)
			<-ctx.Done()
			canceled <- ctx.Err()
			return jobResult{}, ctx.Err()
		})
		observations := make(chan Observation, 1)
		w, err := New("mail", bus, transport, Options{
			Queues:  []string{"jobs"},
			Lease:   30 * time.Millisecond,
			Observe: func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		<-started
		observation := <-observations
		if observation.Outcome != OutcomeLeaseLost || !errors.Is(observation.Err, staffetta.ErrLeaseLost) {
			t.Errorf("Observation = %+v, want lease lost", observation)
		}
		if ctxErr := <-canceled; ctxErr == nil {
			t.Error("handler context was not canceled after lease loss")
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
		if transport.ackCount() != 0 {
			t.Errorf("Ack called %d times after lease loss, want 0", transport.ackCount())
		}
	})
}

func TestWorkerCrashBeforeAckRedeliversAndHandlerRunsTwice(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		mem := memory.New(memory.Options{})
		var ackAttempts atomic.Int32
		transport := &wrappedTransport{Transport: mem}
		transport.ackFn = func(ctx context.Context, lease staffetta.Lease) error {
			if ackAttempts.Add(1) == 1 {
				return staffetta.ErrLeaseLost
			}
			return mem.Ack(ctx, lease)
		}
		publishJob(t, transport, "jobs", "duplicate")
		var calls atomic.Int32
		bus := jobBus(t, "jobs", func(context.Context, job) (jobResult, error) {
			calls.Add(1)
			return jobResult{OK: true}, nil
		})
		observations := make(chan Observation, 4)
		w, err := New("mail", bus, transport, Options{
			Queues:          []string{"jobs"},
			Lease:           50 * time.Millisecond,
			MaxAttempts:     5,
			MessageTimeout:  time.Second,
			ShutdownTimeout: time.Second,
			Observe:         func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		var outcomes []Outcome
		for len(outcomes) < 2 {
			observation := <-observations
			outcomes = append(outcomes, observation.Outcome)
		}
		if outcomes[0] != OutcomeLeaseLost || outcomes[1] != OutcomeAck {
			t.Errorf("outcomes = %v, want lease lost then ack", outcomes)
		}
		if calls.Load() != 2 {
			t.Errorf("handler calls = %d, want 2 for at-least-once redelivery", calls.Load())
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerNestedSendUsesHandlerIdentity(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		envelope := jobEnvelope(t, "jobs", "nested")
		envelope.CorrelationID = uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
		if err := transport.Publish(t.Context(), "jobs", envelope, 0); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		follow := staffetta.Command[job, jobResult]("jobs.follow", 1).OnQueue("out")
		handled := make(chan struct{})
		bus := jobBus(t, "jobs", func(ctx context.Context, input job) (jobResult, error) {
			sender, err := staffetta.NewSender(transport, staffetta.DefaultEnvelopeOptions())
			if err != nil {
				return jobResult{}, err
			}
			if _, err := sender.Send(ctx, follow, input, staffetta.SendOptions{}); err != nil {
				return jobResult{}, err
			}
			close(handled)
			return jobResult{OK: true}, nil
		})
		w, err := New("mail", bus, transport, Options{Queues: []string{"jobs"}})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		<-handled
		out, err := transport.Receive(t.Context(), "out", time.Minute)
		if err != nil {
			t.Fatalf("Receive out: %v", err)
		}
		if out.Envelope.Name != "jobs.follow" || out.Envelope.CausationID != envelope.ID || out.Envelope.CorrelationID != envelope.CorrelationID {
			t.Errorf("nested envelope = %+v, want causation %s correlation %s", out.Envelope, envelope.ID, envelope.CorrelationID)
		}
		if err := transport.Ack(t.Context(), out.Lease); err != nil {
			t.Fatalf("Ack out: %v", err)
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
	})
}

func TestWorkerSeveralWorkersOnOneQueue(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		transport := memory.New(memory.Options{})
		const count = 20
		for index := range count {
			publishJob(t, transport, "jobs", fmt.Sprintf("job-%d", index))
		}
		var calls atomic.Int32
		handled := make(chan struct{}, count)
		bus := jobBus(t, "jobs", func(_ context.Context, input job) (jobResult, error) {
			calls.Add(1)
			handled <- struct{}{}
			if input.Label == "" {
				t.Error("empty label")
			}
			return jobResult{OK: true}, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		var dones []<-chan error
		for index := range 3 {
			w, err := New(fmt.Sprintf("worker_%d", index), bus, transport, Options{
				Queues:          []string{"jobs"},
				ShutdownTimeout: time.Second,
			})
			if err != nil {
				t.Fatalf("New %d: %v", index, err)
			}
			dones = append(dones, startWorker(t, w, ctx))
		}
		for range count {
			<-handled
		}
		cancel()
		for index, done := range dones {
			if err := <-done; err != nil {
				t.Errorf("worker %d Run = %v", index, err)
			}
		}
		if calls.Load() != count {
			t.Errorf("handler calls = %d, want %d", calls.Load(), count)
		}
		counts, err := transport.Counts("jobs")
		if err != nil || counts != (memory.Counts{}) {
			t.Errorf("Counts = %+v, %v", counts, err)
		}
	})
}

func TestWorkerMarkerNeverAppearsInStaffettaText(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const payloadMarker = "PAYLOAD-SECRET-MARKER"
		const headerMarker = "HEADER-SECRET-MARKER"
		const panicMarker = "PANIC-SECRET-MARKER"
		transport := memory.New(memory.Options{})
		envelope := jobEnvelope(t, "jobs", payloadMarker)
		envelope.Headers = map[string]string{"tenant": headerMarker}
		if err := transport.Publish(t.Context(), "jobs", envelope, 0); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		panicEnvelope := jobEnvelope(t, "jobs", "panic")
		if err := transport.Publish(t.Context(), "jobs", panicEnvelope, 0); err != nil {
			t.Fatalf("Publish panic: %v", err)
		}
		const handlerMarker = "HANDLER-SECRET-MARKER"
		bus := jobBus(t, "jobs", func(_ context.Context, input job) (jobResult, error) {
			if input.Label == "panic" {
				panic(panicMarker)
			}
			return jobResult{}, errors.New(handlerMarker)
		})
		observations := make(chan Observation, 4)
		w, err := New("mail", bus, transport, Options{
			Queues:      []string{"jobs"},
			MaxAttempts: 1,
			Observe:     func(observation Observation) { observations <- observation },
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		runCtx, cancel := context.WithCancel(t.Context())
		done := startWorker(t, w, runCtx)
		for range 2 {
			observation := <-observations
			text := fmt.Sprintf("%+v", observation)
			if strings.Contains(text, payloadMarker) || strings.Contains(text, headerMarker) || strings.Contains(text, panicMarker) {
				t.Errorf("Observation leaks marker: %s", text)
			}
		}
		if runErr := stopWorker(t, done, cancel); runErr != nil {
			t.Errorf("Run = %v, want nil", runErr)
		}
		letters, err := transport.DeadLetters("jobs")
		if err != nil {
			t.Fatalf("DeadLetters: %v", err)
		}
		text := fmt.Sprintf("%+v", letters)
		for _, marker := range []string{payloadMarker, headerMarker, panicMarker, handlerMarker} {
			if strings.Contains(text, marker) {
				t.Errorf("DeadLetters leaks marker %q: %s", marker, text)
			}
		}
	})
}
