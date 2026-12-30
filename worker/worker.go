// Package worker runs Staffetta messages received from a Transport.
//
// A message can run more than once, so handlers must be safe to repeat.
// Nothing in this package recognises duplicates for a handler. It supplies no
// transport, storage or ordering guarantee.
package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/internal/failure"
)

// Outcome is what the worker did with one delivery.
type Outcome string

// Worker outcomes reported to Observe. OutcomeLeaseLost also covers a result
// that the transport could not record; the message then comes back after its
// lease ends. OutcomeReleased is a message given back by a forced shutdown.
const (
	OutcomeAck        Outcome = "ack"
	OutcomeRetry      Outcome = "retry"
	OutcomeDeadLetter Outcome = "dead_letter"
	OutcomeLeaseLost  Outcome = "lease_lost"
	OutcomeReleased   Outcome = "released"
)

// Observation is one worker outcome. It never carries a payload or headers.
// A handler's own error text can contain anything, so the application decides
// whether to log Err.
type Observation struct {
	Err       error
	Name      string
	Queue     string
	Outcome   Outcome
	Reason    staffetta.Reason
	Duration  time.Duration
	Version   int
	Attempt   int
	MessageID uuid.UUID
}

// PanicError reports a handler panic without the panic value. The value is
// available as Value through errors.As.
type PanicError struct {
	Value any
}

// Error returns the panic message without the panic value.
func (e *PanicError) Error() string {
	return "staffetta: handler panicked"
}

// Format writes the same text for every verb. Without it, verbs such as %#v
// would print the panic value.
func (e *PanicError) Format(state fmt.State, _ rune) {
	_, _ = io.WriteString(state, e.Error())
}

// Options configures a Worker. Zero durations, limits and concurrency use the
// documented defaults; negative values and a retry maximum below the base are
// refused. Queue names, such as "jobs.mail_1", consist of dot-separated
// segments that start with an ASCII lowercase letter and otherwise contain
// only ASCII lowercase letters, digits or underscores.
type Options struct {
	Codec           staffetta.Codec
	Observe         func(Observation)
	Queues          []string
	Concurrency     int
	MaxAttempts     int
	MessageTimeout  time.Duration
	Lease           time.Duration
	RetryBase       time.Duration
	RetryMax        time.Duration
	ShutdownTimeout time.Duration
}

type config struct {
	codec           staffetta.Codec
	observe         func(Observation)
	random          func() float64
	queues          []string
	capabilities    staffetta.Capabilities
	concurrency     int
	maxAttempts     int
	messageTimeout  time.Duration
	lease           time.Duration
	retryBase       time.Duration
	retryMax        time.Duration
	shutdownTimeout time.Duration
}

// Worker receives messages from its queues and runs them on the bus.
type Worker struct {
	bus       *staffetta.Bus
	transport staffetta.Transport
	name      string
	cfg       config
	started   atomic.Bool
}

// New validates the worker and its options. The worker name, such as
// "mail.worker_1", consists of dot-separated segments that start with an
// ASCII lowercase letter and otherwise contain only ASCII lowercase letters,
// digits or underscores.
func New(name string, bus *staffetta.Bus, transport staffetta.Transport, options Options) (*Worker, error) {
	var problems []error
	if !validName(name) {
		problems = append(problems, errors.New(`worker: name must follow the message name grammar (for example "mail.worker_1")`))
	}
	if bus == nil {
		problems = append(problems, errors.New("worker: nil bus"))
	}
	if transport == nil {
		problems = append(problems, errors.New("worker: nil transport"))
	}
	queues := slices.Clone(options.Queues)
	if len(queues) == 0 {
		problems = append(problems, errors.New("worker: queues are required"))
	}
	seen := make(map[string]struct{}, len(queues))
	for _, queue := range queues {
		if !validName(queue) {
			problems = append(problems, fmt.Errorf(`worker: queue %q must follow the message name grammar (for example "jobs.mail_1")`, queue))
		}
		if _, duplicate := seen[queue]; duplicate {
			problems = append(problems, fmt.Errorf("worker: duplicate queue %q", queue))
		}
		seen[queue] = struct{}{}
	}
	if bus != nil && len(queues) > 0 {
		withHandlers := make(map[string]bool)
		for _, descriptor := range bus.Descriptors() {
			if descriptor.Queue != "" && len(descriptor.Handlers) > 0 {
				withHandlers[descriptor.Queue] = true
			}
		}
		for _, queue := range queues {
			if validName(queue) && !withHandlers[queue] {
				problems = append(problems, fmt.Errorf("worker: queue %q has no handler on the bus", queue))
			}
		}
	}
	concurrency := options.Concurrency
	if concurrency == 0 {
		concurrency = defaultConcurrency
	} else if concurrency < 0 {
		problems = append(problems, errors.New("worker: concurrency must not be negative"))
	}
	attempts := options.MaxAttempts
	if attempts == 0 {
		attempts = defaultMaxAttempts
	} else if attempts < 0 {
		problems = append(problems, errors.New("worker: max attempts must not be negative"))
	}
	messageTimeout, problem := normalizeDuration("message timeout", options.MessageTimeout, defaultMessageTimeout)
	if problem != nil {
		problems = append(problems, problem)
	}
	lease, problem := normalizeDuration("lease", options.Lease, defaultLease)
	if problem != nil {
		problems = append(problems, problem)
	}
	retryBase, problem := normalizeDuration("retry base", options.RetryBase, defaultRetryBase)
	if problem != nil {
		problems = append(problems, problem)
	}
	retryMax, problem := normalizeDuration("retry max", options.RetryMax, defaultRetryMax)
	if problem != nil {
		problems = append(problems, problem)
	}
	shutdownTimeout, problem := normalizeDuration("shutdown timeout", options.ShutdownTimeout, defaultShutdownTimeout)
	if problem != nil {
		problems = append(problems, problem)
	}
	if retryBase > retryMax {
		problems = append(problems, errors.New("worker: retry max must not be below retry base"))
	}
	if len(problems) > 0 {
		return nil, errors.Join(problems...)
	}
	codec := options.Codec
	if codec == nil {
		codec = staffetta.NewJSONCodec(staffetta.DefaultLimits())
	}
	return &Worker{
		name:      name,
		bus:       bus,
		transport: transport,
		cfg: config{
			queues:          queues,
			codec:           codec,
			observe:         options.Observe,
			random:          defaultRandom,
			capabilities:    transport.Capabilities(),
			concurrency:     concurrency,
			maxAttempts:     attempts,
			messageTimeout:  messageTimeout,
			lease:           lease,
			retryBase:       retryBase,
			retryMax:        retryMax,
			shutdownTimeout: shutdownTimeout,
		},
	}, nil
}

func normalizeDuration(label string, value, fallback time.Duration) (time.Duration, error) {
	if value == 0 {
		return fallback, nil
	}
	if value < 0 {
		return 0, fmt.Errorf("worker: %s must not be negative", label)
	}
	return value, nil
}

// Descriptor returns the worker's name and queues.
func (w *Worker) Descriptor() staffetta.WorkerDescriptor {
	if w == nil {
		return staffetta.WorkerDescriptor{}
	}
	return staffetta.WorkerDescriptor{Name: w.name, Queues: slices.Clone(w.cfg.queues)}
}

func renewInterval(lease time.Duration) time.Duration {
	interval := lease / 3
	if interval <= 0 {
		return time.Nanosecond
	}
	return interval
}

func validName(name string) bool {
	if name == "" || strings.TrimSpace(name) != name {
		return false
	}
	for segment := range strings.SplitSeq(name, ".") {
		if segment == "" || segment[0] < 'a' || segment[0] > 'z' {
			return false
		}
		for index := 1; index < len(segment); index++ {
			letter := segment[index]
			if (letter < 'a' || letter > 'z') && (letter < '0' || letter > '9') && letter != '_' {
				return false
			}
		}
	}
	return true
}

type outcomeAction uint8

const (
	actionAck outcomeAction = iota
	actionRetry
	actionDead
	actionRelease
)

type deliveryRun struct {
	startedAt time.Time
	lease     staffetta.Lease
	queue     string
	envelope  staffetta.Envelope
	forced    bool
}

type runState struct {
	worker     *Worker
	baseCtx    context.Context
	actionCtx  context.Context
	cancelRun  context.CancelFunc
	slots      *slotPool
	fatal      chan error
	force      chan struct{}
	deliveries sync.WaitGroup
	active     atomic.Int32
	handlers   atomic.Int32
}

var (
	errHandlerExited  = errors.New("staffetta: handler exited without returning")
	errHandlerTimeout = errors.New("staffetta: handler timed out")
)

// Run processes messages until ctx ends or the transport closes. A second Run
// on the same worker is an error.
//
// When ctx ends, the worker stops receiving and drains running handlers,
// including any delivery already claimed by a Receive that returns during
// shutdown. Those handlers get ShutdownTimeout to finish. After that their
// contexts are cancelled and their messages are given back, which adds at most
// three seconds. Run returns nil when every handler has returned, an error
// with the number of handlers that ignored their context, and ErrClosed when
// the transport closed before the work was done.
func (w *Worker) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("worker: nil context")
	}
	if !w.started.CompareAndSwap(false, true) {
		return errors.New("worker: already running")
	}
	if err := ctx.Err(); err != nil {
		return nil
	}
	baseCtx := context.WithoutCancel(ctx)
	runCtx, cancelRun := context.WithCancel(baseCtx)
	defer cancelRun()
	actionCtx, cancelActions := context.WithCancel(baseCtx)
	defer cancelActions()
	state := &runState{
		worker:    w,
		baseCtx:   baseCtx,
		actionCtx: actionCtx,
		cancelRun: cancelRun,
		slots:     newSlotPool(w.cfg.concurrency),
		fatal:     make(chan error, 1),
		force:     make(chan struct{}),
	}
	var receivers sync.WaitGroup
	for _, queue := range w.cfg.queues {
		receivers.Go(func() { state.receiveLoop(runCtx, queue) })
	}
	var stopErr error
	select {
	case <-ctx.Done():
	case stopErr = <-state.fatal:
	}
	cancelRun()
	receivers.Wait()

	drained := make(chan struct{})
	go func() {
		state.deliveries.Wait()
		close(drained)
	}()
	finished := false
	if stopErr == nil {
		grace := time.NewTimer(w.cfg.shutdownTimeout)
		defer grace.Stop()
		select {
		case <-drained:
			finished = true
		case stopErr = <-state.fatal:
		case <-grace.C:
		}
	}
	if !finished {
		close(state.force)
		actionLimit := time.AfterFunc(forcedStopLimit, cancelActions)
		defer actionLimit.Stop()
		// One limit for the handlers, one for the transport, one to spare.
		hardLimit := time.NewTimer(3 * forcedStopLimit)
		defer hardLimit.Stop()
		select {
		case <-drained:
		case <-hardLimit.C:
		}
	}
	return state.stopError(stopErr)
}

func (s *runState) stopError(stopErr error) error {
	if stopErr == nil {
		select {
		case stopErr = <-s.fatal:
		default:
		}
	}
	var leftover error
	if running := s.handlers.Load(); running > 0 {
		leftover = fmt.Errorf("worker %q stopped with %d handler(s) still running", s.worker.name, running)
	} else if unfinished := s.active.Load(); unfinished > 0 {
		leftover = fmt.Errorf("worker %q stopped with %d unfinished deliveries", s.worker.name, unfinished)
	}
	if stopErr == nil {
		return leftover
	}
	if leftover == nil {
		return stopErr
	}
	return errors.Join(stopErr, leftover)
}

func (s *runState) receiveLoop(runCtx context.Context, queue string) {
	cfg := s.worker.cfg
	pause := time.Duration(len(cfg.queues)) * pauseFactor * receiveTurn
	failures := 0
	request := s.slots.request(time.Time{})
	for {
		if !s.slots.wait(runCtx, request) {
			return
		}
		receiveCtx, hold := s.slots.beginReceive(runCtx)
		delivery, err := s.worker.transport.Receive(receiveCtx, queue, cfg.lease)
		preempted := s.slots.endReceive(hold)
		if err == nil {
			failures = 0
			// Ask for the next slot first. A handler that finishes at once
			// would otherwise give its slot to an empty queue.
			request = s.slots.request(time.Time{})
			//nolint:contextcheck // A delivery outlives runCtx, so it uses the contexts in s.
			s.startDelivery(queue, delivery)
			continue
		}
		s.slots.release()
		if runCtx.Err() != nil {
			return
		}
		if errors.Is(err, staffetta.ErrClosed) {
			s.reportFatal(staffetta.ErrClosed)
			return
		}
		if preempted {
			request = s.slots.request(time.Now().Add(pause))
			continue
		}
		failures++
		if !sleepBackoff(runCtx, backoffDelay(failures, cfg.retryBase, cfg.retryMax, cfg.random)) {
			return
		}
		request = s.slots.request(time.Time{})
	}
}

func (s *runState) startDelivery(queue string, delivery staffetta.Delivery) {
	run := &deliveryRun{
		queue:     queue,
		lease:     delivery.Lease,
		envelope:  delivery.Envelope,
		startedAt: time.Now(),
	}
	run.envelope.Attempt = max(1, run.envelope.Attempt)
	s.active.Add(1)
	s.deliveries.Go(func() {
		defer s.active.Add(-1)
		defer s.slots.release()
		s.processDelivery(run)
	})
}

func (s *runState) processDelivery(run *deliveryRun) {
	cfg := s.worker.cfg
	attempt := run.envelope.Attempt
	if err := run.envelope.Validate(); err != nil {
		s.finalize(run, actionDead, staffetta.ReasonInvalidEnvelope, fmt.Errorf("%w: %w", staffetta.ErrInvalidEnvelope, err))
		return
	}
	if attempt > cfg.maxAttempts {
		s.finalize(run, actionDead, staffetta.ReasonAttempts, fmt.Errorf("worker: attempt %d exceeds the limit %d", attempt, cfg.maxAttempts))
		return
	}
	outcome := s.runHandler(run)
	run.forced = outcome.forced
	handlerErr := outcome.err
	switch {
	case outcome.leaseLost:
		s.observe(run, OutcomeLeaseLost, "", staffetta.ErrLeaseLost)
	case handlerErr == nil:
		s.finalize(run, actionAck, "", nil)
	case outcome.forced:
		s.finalize(run, actionRelease, "", handlerErr)
	case staffetta.IsPermanent(handlerErr):
		s.finalize(run, actionDead, staffetta.ReasonPermanent, handlerErr)
	case failure.IsBefore(handlerErr) && errors.Is(handlerErr, staffetta.ErrInvalidEnvelope):
		s.finalize(run, actionDead, staffetta.ReasonInvalidEnvelope, handlerErr)
	case failure.IsBefore(handlerErr) && errors.Is(handlerErr, staffetta.ErrDecode):
		s.finalize(run, actionDead, staffetta.ReasonDecode, handlerErr)
	case attempt >= cfg.maxAttempts:
		s.finalize(run, actionDead, staffetta.ReasonAttempts, handlerErr)
	default:
		s.finalize(run, actionRetry, "", handlerErr)
	}
}

// outcomeContext bounds the transport call that records an outcome. A forced
// stop has its own limit, because actionCtx may have ended already.
func (s *runState) outcomeContext(forced bool) (context.Context, context.CancelFunc) {
	if forced {
		return context.WithTimeout(s.baseCtx, forcedStopLimit)
	}
	return s.actionCtx, func() {}
}

type handlerOutcome struct {
	err       error
	forced    bool
	leaseLost bool
}

// runHandler runs the handler and keeps its lease until it returns. After a
// forced stop it waits only for forcedStopLimit.
func (s *runState) runHandler(run *deliveryRun) handlerOutcome {
	cfg := s.worker.cfg
	handlerCtx, cancel := context.WithTimeout(s.baseCtx, cfg.messageTimeout)
	defer cancel()
	done := make(chan error, 1)
	s.handlers.Add(1)
	go func() {
		var err error
		returned := false
		defer func() {
			if recovered := recover(); recovered != nil {
				err = &PanicError{Value: recovered}
			} else if !returned {
				err = errHandlerExited
			}
			s.handlers.Add(-1)
			done <- err
		}()
		err = s.worker.bus.Process(handlerCtx, run.envelope, cfg.codec)
		returned = true
	}()

	timeout := time.NewTimer(cfg.messageTimeout)
	defer timeout.Stop()
	leaseEnds := run.startedAt.Add(cfg.lease)
	leaseTimer := time.NewTimer(time.Until(leaseEnds))
	defer leaseTimer.Stop()
	renewCtx, cancelRenew := context.WithCancel(s.baseCtx)
	defer cancelRenew()
	renewTimer := time.NewTimer(renewInterval(cfg.lease))
	defer renewTimer.Stop()
	renew := renewTimer.C
	if !cfg.capabilities.LeaseExtension {
		renew = nil
	}
	type renewal struct {
		sentAt time.Time
		err    error
	}
	renewed := make(chan renewal, 1)
	force := s.force
	var forceLimit <-chan time.Time
	var outcome handlerOutcome
	timedOut := false
	renewFailures := 0
	loseLease := func() {
		outcome.leaseLost = true
		renew = nil
		cancel()
	}
	for {
		select {
		case err := <-done:
			if timedOut && (err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				err = errHandlerTimeout
			}
			outcome.err = err
			return outcome
		case <-force:
			force = nil
			outcome.forced = true
			cancel()
			limit := time.NewTimer(forcedStopLimit)
			defer limit.Stop()
			forceLimit = limit.C
		case <-forceLimit:
			outcome.err = context.Canceled
			return outcome
		case <-timeout.C:
			timedOut = true
			renew = nil
			cancel()
		case <-leaseTimer.C:
			loseLease()
		case <-renew:
			renew = nil
			sentAt := time.Now()
			callCtx, cancelCall := context.WithDeadline(renewCtx, leaseEnds)
			// The call runs beside the loop, so that a slow transport cannot
			// delay a timeout, a lost lease or the end of the handler.
			s.deliveries.Go(func() {
				defer cancelCall()
				_, err := s.worker.transport.Extend(callCtx, run.lease, cfg.lease)
				renewed <- renewal{sentAt: sentAt, err: err}
			})
		case result := <-renewed:
			switch {
			case result.err == nil:
				renewFailures = 0
				leaseEnds = result.sentAt.Add(cfg.lease)
				leaseTimer.Reset(time.Until(leaseEnds))
				renewTimer.Reset(renewInterval(cfg.lease))
			case errors.Is(result.err, staffetta.ErrLeaseLost):
				loseLease()
			case errors.Is(result.err, staffetta.ErrClosed):
				s.reportFatal(staffetta.ErrClosed)
				loseLease()
			default:
				renewFailures++
				wait := backoffDelay(renewFailures, cfg.retryBase, cfg.retryMax, cfg.random)
				renewTimer.Reset(min(wait, renewInterval(renewInterval(cfg.lease))))
			}
			if !timedOut && !outcome.leaseLost {
				renew = renewTimer.C
			}
		}
	}
}

// finalize records the outcome in the transport and then reports it. When the
// transport cannot record it, the message comes back after its lease ends.
func (s *runState) finalize(run *deliveryRun, action outcomeAction, reason staffetta.Reason, failure error) {
	ctx, cancel := s.outcomeContext(run.forced)
	defer cancel()
	cfg := s.worker.cfg
	transport := s.worker.transport
	outcome := OutcomeAck
	call := func() error { return transport.Ack(ctx, run.lease) }
	switch action {
	case actionAck:
	case actionRetry:
		outcome = OutcomeRetry
		delay := backoffDelay(run.envelope.Attempt, cfg.retryBase, cfg.retryMax, cfg.random)
		call = func() error { return transport.Retry(ctx, run.lease, delay) }
	case actionDead:
		outcome = OutcomeDeadLetter
		call = func() error { return transport.DeadLetter(ctx, run.lease, reason) }
	case actionRelease:
		outcome = OutcomeReleased
		call = func() error { return transport.Retry(ctx, run.lease, 0) }
	}
	if err := s.callTransport(ctx, call); err != nil {
		if errors.Is(err, staffetta.ErrClosed) {
			s.reportFatal(staffetta.ErrClosed)
		}
		s.observe(run, OutcomeLeaseLost, "", err)
		return
	}
	s.observe(run, outcome, reason, failure)
}

func (s *runState) callTransport(ctx context.Context, call func() error) error {
	cfg := s.worker.cfg
	failures := 0
	for {
		err := call()
		if err == nil {
			return nil
		}
		if errors.Is(err, staffetta.ErrLeaseLost) || errors.Is(err, staffetta.ErrClosed) {
			return err
		}
		failures++
		if !sleepBackoff(ctx, backoffDelay(failures, cfg.retryBase, cfg.retryMax, cfg.random)) {
			return ctx.Err()
		}
	}
}

func (s *runState) observe(run *deliveryRun, outcome Outcome, reason staffetta.Reason, err error) {
	observe := s.worker.cfg.observe
	if observe == nil {
		return
	}
	defer func() { _ = recover() }()
	observe(Observation{
		MessageID: run.envelope.ID,
		Name:      run.envelope.Name,
		Version:   run.envelope.Version,
		Queue:     run.queue,
		Attempt:   run.envelope.Attempt,
		Duration:  time.Since(run.startedAt),
		Outcome:   outcome,
		Reason:    reason,
		Err:       err,
	})
}

func (s *runState) reportFatal(err error) {
	select {
	case s.fatal <- err:
	default:
	}
	s.cancelRun()
}
