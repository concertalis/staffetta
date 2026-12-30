// Package memory is an in-process Staffetta transport for tests and
// development. Everything is lost when the process stops: there is no
// persistence, no restart survival and no ordering guarantee.
package memory

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
)

const (
	defaultMaxMessages     = 10000
	defaultMaxPayloadBytes = 1 << 20
)

// Options configures a memory transport. Zero or negative limits use the
// defaults: 10,000 messages and 1 MiB payloads.
type Options struct {
	MaxMessages     int
	MaxPayloadBytes int
}

// DeadLetter is the operator view of one dead letter. It never carries a
// payload or headers.
type DeadLetter struct {
	Time    time.Time
	Name    string
	Reason  staffetta.Reason
	Version int
	Attempt int
	ID      uuid.UUID
}

// Counts is the number of messages on a queue by state.
type Counts struct {
	Waiting int
	Leased  int
	Delayed int
	Dead    int
}

type messageState uint8

const (
	stateWaiting messageState = iota
	stateLeased
	stateDelayed
	stateDead
)

type storedMessage struct {
	readyAt      time.Time
	leaseExpires time.Time
	deadAt       time.Time
	leaseToken   string
	deadReason   staffetta.Reason
	envelope     staffetta.Envelope
	state        messageState
	attempt      int
}

type queueState struct {
	messages map[uuid.UUID]*storedMessage
}

type leaseRef struct {
	queue *queueState
	msg   *storedMessage
}

// Transport is an in-memory staffetta.Transport. It is safe for concurrent
// use and promises no delivery order.
type Transport struct {
	notify          chan struct{}
	now             func() time.Time
	queues          map[string]*queueState
	leases          map[string]leaseRef
	maxMessages     int
	maxPayloadBytes int
	total           int
	closed          bool
	mu              sync.Mutex
}

// New returns an open memory transport.
func New(options Options) *Transport {
	transport := &Transport{
		maxMessages:     options.MaxMessages,
		maxPayloadBytes: options.MaxPayloadBytes,
		now:             time.Now,
		queues:          make(map[string]*queueState),
		leases:          make(map[string]leaseRef),
		notify:          make(chan struct{}),
	}
	if transport.maxMessages <= 0 {
		transport.maxMessages = defaultMaxMessages
	}
	if transport.maxPayloadBytes <= 0 {
		transport.maxPayloadBytes = defaultMaxPayloadBytes
	}
	return transport
}

// Capabilities reports that the memory transport is not durable, can extend
// leases and delay messages, and bounds payloads.
func (t *Transport) Capabilities() staffetta.Capabilities {
	return staffetta.Capabilities{
		Durable:         false,
		LeaseExtension:  true,
		DelayedDelivery: true,
		MaxPayloadBytes: t.maxPayloadBytes,
	}
}

// Publish validates and stores a copy of the envelope. It returns
// ErrQueueFull at once when the transport is full and never drops a message.
// While the queue holds a message with the same ID, dead letters included, it
// returns ErrDuplicateMessage.
func (t *Transport) Publish(ctx context.Context, queue string, envelope staffetta.Envelope, delay time.Duration) error {
	if ctx == nil {
		return errors.New("memory: nil context")
	}
	if err := envelope.Validate(); err != nil {
		return err
	}
	if queue == "" {
		return errors.New("memory: queue name is empty")
	}
	if delay < 0 {
		return errors.New("memory: delay must not be negative")
	}
	if len(envelope.Payload) > t.maxPayloadBytes {
		return errors.New("memory: payload is over the transport limit")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return staffetta.ErrClosed
	}
	q := t.queueLocked(queue)
	if _, exists := q.messages[envelope.ID]; exists {
		return staffetta.ErrDuplicateMessage
	}
	if t.total >= t.maxMessages {
		return staffetta.ErrQueueFull
	}
	now := t.now()
	stored := &storedMessage{
		envelope: cloneEnvelope(envelope),
		state:    stateWaiting,
		attempt:  envelope.Attempt,
	}
	if delay > 0 {
		stored.state = stateDelayed
		stored.readyAt = now.Add(delay)
	}
	q.messages[envelope.ID] = stored
	t.total++
	t.broadcastLocked()
	return nil
}

// Receive waits for one ready message and leases it. The attempt is counted
// when the message is given out, so the first delivery is attempt 1.
func (t *Transport) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error) {
	if ctx == nil {
		return staffetta.Delivery{}, errors.New("memory: nil context")
	}
	if lease <= 0 {
		return staffetta.Delivery{}, errors.New("memory: lease must be positive")
	}
	for {
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			return staffetta.Delivery{}, staffetta.ErrClosed
		}
		if err := ctx.Err(); err != nil {
			t.mu.Unlock()
			return staffetta.Delivery{}, err
		}
		now := t.now()
		q := t.queueLocked(queue)
		if t.expireLocked(q, now) {
			t.broadcastLocked()
		}
		if message := pickWaitingLocked(q); message != nil {
			token := uuid.New().String()
			message.state = stateLeased
			message.attempt++
			message.leaseToken = token
			message.leaseExpires = now.Add(lease)
			t.leases[token] = leaseRef{queue: q, msg: message}
			delivered := cloneEnvelope(message.envelope)
			delivered.Attempt = message.attempt
			t.mu.Unlock()
			return staffetta.Delivery{
				Envelope: delivered,
				Lease:    staffetta.Lease{Token: token},
				Queue:    queue,
			}, nil
		}
		wait := t.notify
		next := nextWakeLocked(q)
		t.mu.Unlock()
		if next.IsZero() {
			select {
			case <-wait:
			case <-ctx.Done():
				return staffetta.Delivery{}, ctx.Err()
			}
			continue
		}
		delay := next.Sub(t.now())
		if delay <= 0 {
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-wait:
			stopTimer(timer)
		case <-ctx.Done():
			stopTimer(timer)
			return staffetta.Delivery{}, ctx.Err()
		case <-timer.C:
		}
	}
}

// Extend replaces a live lease's expiry with now plus d and returns it.
func (t *Transport) Extend(ctx context.Context, lease staffetta.Lease, d time.Duration) (time.Time, error) {
	if d <= 0 {
		return time.Time{}, errors.New("memory: lease extension must be positive")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkCallLocked(ctx); err != nil {
		return time.Time{}, err
	}
	message, err := t.leaseLocked(lease)
	if err != nil {
		return time.Time{}, err
	}
	previous := message.leaseExpires
	expires := t.now().Add(d)
	message.leaseExpires = expires
	if expires.Before(previous) {
		t.broadcastLocked()
	}
	return expires, nil
}

// Ack removes a message that a live lease holds.
func (t *Transport) Ack(ctx context.Context, lease staffetta.Lease) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkCallLocked(ctx); err != nil {
		return err
	}
	ref, err := t.leaseRefLocked(lease)
	if err != nil {
		return err
	}
	delete(t.leases, lease.Token)
	ref.msg.state = stateWaiting
	delete(ref.queue.messages, ref.msg.envelope.ID)
	t.total--
	t.broadcastLocked()
	return nil
}

// Retry releases a live lease so the message is delivered again after delay.
func (t *Transport) Retry(ctx context.Context, lease staffetta.Lease, delay time.Duration) error {
	if delay < 0 {
		return errors.New("memory: delay must not be negative")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkCallLocked(ctx); err != nil {
		return err
	}
	ref, err := t.leaseRefLocked(lease)
	if err != nil {
		return err
	}
	delete(t.leases, lease.Token)
	ref.msg.leaseToken = ""
	ref.msg.leaseExpires = time.Time{}
	if delay > 0 {
		ref.msg.state = stateDelayed
		ref.msg.readyAt = t.now().Add(delay)
	} else {
		ref.msg.state = stateWaiting
		ref.msg.readyAt = time.Time{}
	}
	t.broadcastLocked()
	return nil
}

// DeadLetter moves a live lease's message to the dead-letter list.
func (t *Transport) DeadLetter(ctx context.Context, lease staffetta.Lease, reason staffetta.Reason) error {
	if !validReason(reason) {
		return errors.New("memory: invalid dead-letter reason")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkCallLocked(ctx); err != nil {
		return err
	}
	ref, err := t.leaseRefLocked(lease)
	if err != nil {
		return err
	}
	delete(t.leases, lease.Token)
	ref.msg.leaseToken = ""
	ref.msg.leaseExpires = time.Time{}
	ref.msg.state = stateDead
	ref.msg.deadReason = reason
	ref.msg.deadAt = t.now()
	t.broadcastLocked()
	return nil
}

// DeadLetters lists the dead letters of a queue without payloads or headers.
func (t *Transport) DeadLetters(queue string) ([]DeadLetter, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, staffetta.ErrClosed
	}
	q := t.queues[queue]
	if q == nil {
		return []DeadLetter{}, nil
	}
	letters := make([]DeadLetter, 0)
	for _, message := range q.messages {
		if message.state != stateDead {
			continue
		}
		letters = append(letters, DeadLetter{
			ID:      message.envelope.ID,
			Name:    message.envelope.Name,
			Version: message.envelope.Version,
			Attempt: message.attempt,
			Reason:  message.deadReason,
			Time:    message.deadAt,
		})
	}
	slices.SortFunc(letters, func(left, right DeadLetter) int {
		if left.Time.Before(right.Time) {
			return -1
		}
		if right.Time.Before(left.Time) {
			return 1
		}
		return strings.Compare(left.ID.String(), right.ID.String())
	})
	return letters, nil
}

// Counts returns the number of messages on a queue by state.
func (t *Transport) Counts(queue string) (Counts, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return Counts{}, staffetta.ErrClosed
	}
	var counts Counts
	q := t.queues[queue]
	if q == nil {
		return counts, nil
	}
	now := t.now()
	for _, message := range q.messages {
		switch message.state {
		case stateWaiting:
			counts.Waiting++
		case stateLeased:
			if now.Before(message.leaseExpires) {
				counts.Leased++
			} else {
				counts.Waiting++
			}
		case stateDelayed:
			if now.Before(message.readyAt) {
				counts.Delayed++
			} else {
				counts.Waiting++
			}
		case stateDead:
			counts.Dead++
		}
	}
	return counts, nil
}

// ReplayDeadLetters puts the explicitly named dead letters back on a queue.
// It refuses an empty list, resets the attempt count to 0 and keeps each ID.
func (t *Transport) ReplayDeadLetters(queue string, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return errors.New("memory: replay needs explicit message IDs")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return staffetta.ErrClosed
	}
	q := t.queues[queue]
	if q == nil {
		return errors.New("memory: dead letter not found")
	}
	seen := make(map[uuid.UUID]struct{}, len(ids))
	messages := make([]*storedMessage, 0, len(ids))
	for _, id := range ids {
		if _, duplicate := seen[id]; duplicate {
			return errors.New("memory: duplicate message ID for replay")
		}
		seen[id] = struct{}{}
		message := q.messages[id]
		if message == nil || message.state != stateDead {
			return errors.New("memory: dead letter not found")
		}
		messages = append(messages, message)
	}
	for _, message := range messages {
		message.state = stateWaiting
		message.attempt = 0
		message.readyAt = time.Time{}
		message.deadReason = ""
		message.deadAt = time.Time{}
	}
	t.broadcastLocked()
	return nil
}

// Close wakes every receiver and makes every later call return ErrClosed.
// Calling Close more than once is fine.
func (t *Transport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	t.broadcastLocked()
	return nil
}

func (t *Transport) queueLocked(name string) *queueState {
	q := t.queues[name]
	if q == nil {
		q = &queueState{messages: make(map[uuid.UUID]*storedMessage)}
		t.queues[name] = q
	}
	return q
}

func (t *Transport) broadcastLocked() {
	close(t.notify)
	t.notify = make(chan struct{})
}

func (t *Transport) checkCallLocked(ctx context.Context) error {
	if t.closed {
		return staffetta.ErrClosed
	}
	if ctx == nil {
		return errors.New("memory: nil context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func (t *Transport) leaseRefLocked(lease staffetta.Lease) (leaseRef, error) {
	ref, ok := t.leases[lease.Token]
	if !ok || lease.Token == "" {
		return leaseRef{}, staffetta.ErrLeaseLost
	}
	if ref.msg.state != stateLeased || ref.msg.leaseToken != lease.Token || !t.now().Before(ref.msg.leaseExpires) {
		return leaseRef{}, staffetta.ErrLeaseLost
	}
	return ref, nil
}

func (t *Transport) leaseLocked(lease staffetta.Lease) (*storedMessage, error) {
	ref, err := t.leaseRefLocked(lease)
	if err != nil {
		return nil, err
	}
	return ref.msg, nil
}

func (t *Transport) expireLocked(q *queueState, now time.Time) bool {
	changed := false
	for _, message := range q.messages {
		switch message.state {
		case stateLeased:
			if !now.Before(message.leaseExpires) {
				delete(t.leases, message.leaseToken)
				message.leaseToken = ""
				message.leaseExpires = time.Time{}
				message.state = stateWaiting
				changed = true
			}
		case stateDelayed:
			if !now.Before(message.readyAt) {
				message.readyAt = time.Time{}
				message.state = stateWaiting
				changed = true
			}
		case stateWaiting, stateDead:
		}
	}
	return changed
}

func pickWaitingLocked(q *queueState) *storedMessage {
	for _, message := range q.messages {
		if message.state == stateWaiting {
			return message
		}
	}
	return nil
}

func nextWakeLocked(q *queueState) time.Time {
	var next time.Time
	for _, message := range q.messages {
		var candidate time.Time
		switch message.state {
		case stateLeased:
			candidate = message.leaseExpires
		case stateDelayed:
			candidate = message.readyAt
		case stateWaiting, stateDead:
		}
		if candidate.IsZero() {
			continue
		}
		if next.IsZero() || candidate.Before(next) {
			next = candidate
		}
	}
	return next
}

func cloneEnvelope(envelope staffetta.Envelope) staffetta.Envelope {
	clone := envelope
	clone.Headers = maps.Clone(envelope.Headers)
	clone.TraceContext = maps.Clone(envelope.TraceContext)
	if envelope.Payload != nil {
		clone.Payload = slices.Clone(envelope.Payload)
	}
	return clone
}

func stopTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func validReason(reason staffetta.Reason) bool {
	switch reason {
	case staffetta.ReasonAttempts, staffetta.ReasonPermanent, staffetta.ReasonInvalidEnvelope, staffetta.ReasonDecode:
		return true
	default:
		return false
	}
}
