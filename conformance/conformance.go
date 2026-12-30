// Package conformance runs the transport contract against any adapter.
//
// It checks only the Transport interface: queues, leases, attempts, message
// contents, repeated IDs, delays, dead letters, cancellation, closing,
// concurrent receivers, payload limits and a Receive cancelled as a message
// arrives. It does not test Sender, Worker, descriptors or application
// handlers, and it cannot be called from a runnable example because it needs
// a *testing.T.
//
// Each call to the factory passed to Run must return an open transport that
// shares no stored messages with another, for example by using its own schema
// or table prefix. Scenarios run in parallel and use the same queue names, so
// two transports on one database table would receive each other's messages.
// The factory can be called from several goroutines at the same time. Run
// returns when all scenarios have finished.
//
// An adapter's test calls Run with a fresh transport for each scenario. With a
// fake clock it passes Synctest:
//
//	func TestMyTransport(t *testing.T) {
//		conformance.Run(t, func() staffetta.Transport {
//			return mytransport.New(...)
//		}, conformance.Synctest{})
//	}
//
// With real timers it passes RealTime:
//
//	func TestMyTransportRealClock(t *testing.T) {
//		conformance.Run(t, func() staffetta.Transport {
//			return mytransport.New(...)
//		}, conformance.RealTime{})
//	}
package conformance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
)

// TimeControl owns the clock used by one run of the suite. Synctest runs a
// test inside a fake-clock bubble; RealTime uses real timers.
type TimeControl interface {
	Run(t *testing.T, test func(t *testing.T))
	Wait()
}

// Synctest runs each scenario inside testing/synctest.
type Synctest struct{}

// Run runs test inside a synctest bubble.
func (Synctest) Run(t *testing.T, test func(t *testing.T)) { synctest.Test(t, test) }

// Wait blocks until the bubble goroutines are durably blocked.
func (Synctest) Wait() { synctest.Wait() }

// RealTime runs each scenario with real timers.
type RealTime struct{}

// Run runs test directly.
func (RealTime) Run(t *testing.T, test func(t *testing.T)) { test(t) }

// Wait gives a waiting goroutine a moment to enter its receive call.
func (RealTime) Wait() { time.Sleep(10 * time.Millisecond) }

// Factory returns a fresh, open transport for one scenario. Each call must
// return a transport that shares no stored messages with another, for example
// by using its own schema or table prefix. The factory can be called from
// several goroutines at the same time.
type Factory func() staffetta.Transport

const (
	queue      = "jobs"
	otherQueue = "jobs.other"
	// A correct adapter may take up to 40 ms per call, because Transport
	// requires a ready message in less than 50 ms. These durations leave room
	// for a slow call between the message and the expected expiry or timeout.
	leaseDuration = 600 * time.Millisecond
	delayDuration = 400 * time.Millisecond
	afterLease    = 700 * time.Millisecond
	afterDelay    = 500 * time.Millisecond
	shortWait     = 100 * time.Millisecond
	longWait      = 5 * time.Second
)

// Run executes the transport contract against transports from factory and
// returns after all of its scenarios have finished. Scenarios run in parallel
// and use the same queue names, so each transport from factory must share no
// stored messages with another, for example by using its own schema or table
// prefix, and factory can be called from several goroutines at the same time.
// A nil timeControl means RealTime.
func Run(t *testing.T, factory Factory, timeControl TimeControl) {
	t.Helper()
	if factory == nil {
		t.Fatal("conformance: nil transport factory")
	}
	if timeControl == nil {
		timeControl = RealTime{}
	}
	scenarios := []struct {
		run  func(t *testing.T, tr staffetta.Transport, tc TimeControl)
		name string
	}{
		{testRedelivery, "redelivery after lease expiry"},
		{testStaleLeases, "stale leases change nothing"},
		{testRetryAndAttempts, "retry and attempts"},
		{testContents, "message contents"},
		{testExtend, "extended lease"},
		{testShortenLease, "shortened lease wakes receiver"},
		{testDuplicateID, "repeated message ID"},
		{testDelay, "delayed delivery"},
		{testDeadLetters, "dead letters"},
		{testCancellation, "cancellation"},
		{testClosing, "closing"},
		{testConcurrentReceivers, "concurrent receivers"},
		{testQueueIsolation, "two queues stay separate"},
		{testMaxPayload, "maximum payload"},
		{testCancelAroundArrival, "cancelled receive keeps the message"},
	}
	t.Run("transport", func(t *testing.T) {
		for _, scenario := range scenarios {
			t.Run(scenario.name, func(t *testing.T) {
				t.Parallel()
				timeControl.Run(t, func(t *testing.T) {
					tr := factory()
					defer func() { _ = tr.Close() }()
					scenario.run(t, tr, timeControl)
				})
			})
		}
	})
}

func envelope(id uuid.UUID) staffetta.Envelope {
	return staffetta.Envelope{
		ID:            id,
		Name:          "jobs.run",
		Version:       1,
		CorrelationID: id,
		CreatedAt:     time.Now().UTC(),
		ContentType:   "application/json",
		Headers:       map[string]string{"tenant": "acme"},
		Payload:       []byte("{}"),
	}
}

func publish(t *testing.T, tr staffetta.Transport, id uuid.UUID, delay time.Duration) {
	t.Helper()
	publishTo(t, tr, queue, id, delay)
}

func publishTo(t *testing.T, tr staffetta.Transport, targetQueue string, id uuid.UUID, delay time.Duration) {
	t.Helper()
	if err := tr.Publish(context.Background(), targetQueue, envelope(id), delay); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func receive(t *testing.T, tr staffetta.Transport, lease time.Duration) staffetta.Delivery {
	t.Helper()
	return receiveFrom(t, tr, queue, lease)
}

func receiveWithin(t *testing.T, tr staffetta.Transport, targetQueue string, lease, limit time.Duration) (staffetta.Delivery, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	return tr.Receive(ctx, targetQueue, lease)
}

func receiveFrom(t *testing.T, tr staffetta.Transport, targetQueue string, lease time.Duration) staffetta.Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), longWait)
	defer cancel()
	delivery, err := tr.Receive(ctx, targetQueue, lease)
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	return delivery
}

func expectTimeout(t *testing.T, tr staffetta.Transport) {
	t.Helper()
	expectTimeoutOn(t, tr, queue)
}

func expectTimeoutOn(t *testing.T, tr staffetta.Transport, targetQueue string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), shortWait)
	defer cancel()
	if delivery, err := tr.Receive(ctx, targetQueue, leaseDuration); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Receive with nothing ready = %+v, %v, want DeadlineExceeded", delivery, err)
	}
}

func testRedelivery(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	id := uuid.New()
	publish(t, tr, id, 0)
	first := receive(t, tr, leaseDuration)
	if first.Envelope.ID != id || first.Envelope.Attempt != 1 || first.Lease.Token == "" {
		t.Fatalf("first delivery = %+v", first)
	}
	expectTimeout(t, tr)
	time.Sleep(afterLease)
	second := receive(t, tr, leaseDuration)
	if second.Envelope.ID != id || second.Envelope.Attempt != 2 || second.Lease == first.Lease {
		t.Fatalf("second delivery = %+v, first lease %+v", second, first.Lease)
	}
	if err := tr.Ack(context.Background(), first.Lease); !errors.Is(err, staffetta.ErrLeaseLost) {
		t.Errorf("late Ack of first lease = %v, want ErrLeaseLost", err)
	}
	if err := tr.Ack(context.Background(), second.Lease); err != nil {
		t.Errorf("Ack of current lease = %v", err)
	}
	expectTimeout(t, tr)
}

func testQueueIsolation(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	first := uuid.New()
	publishTo(t, tr, queue, first, 0)
	expectTimeoutOn(t, tr, otherQueue)
	delivery := receiveFrom(t, tr, queue, leaseDuration)
	if delivery.Envelope.ID != first {
		t.Fatalf("delivery on %s = %s, want %s", queue, delivery.Envelope.ID, first)
	}
	if err := tr.Ack(context.Background(), delivery.Lease); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	expectTimeoutOn(t, tr, queue)
	expectTimeoutOn(t, tr, otherQueue)

	second := uuid.New()
	publishTo(t, tr, otherQueue, second, 0)
	expectTimeoutOn(t, tr, queue)
	other := receiveFrom(t, tr, otherQueue, leaseDuration)
	if other.Envelope.ID != second {
		t.Fatalf("delivery on %s = %s, want %s", otherQueue, other.Envelope.ID, second)
	}
	if err := tr.Ack(context.Background(), other.Lease); err != nil {
		t.Errorf("Ack: %v", err)
	}
	expectTimeoutOn(t, tr, queue)
	expectTimeoutOn(t, tr, otherQueue)
}

// jsonStringPayload returns a valid JSON string of exactly length bytes,
// including its quotes. It returns nil when length cannot hold a JSON string.
func jsonStringPayload(length int) []byte {
	if length < 2 {
		return nil
	}
	payload := bytes.Repeat([]byte("x"), length)
	payload[0] = '"'
	payload[length-1] = '"'
	return payload
}

// testMaxPayload publishes a valid JSON string at the limit and one byte over
// it, so an adapter that stores JSON in a JSON column can accept the exact
// limit.
func testMaxPayload(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	limit := tr.Capabilities().MaxPayloadBytes
	if limit <= 0 {
		t.Skip("the transport declares no payload limit")
	}
	if limit < 2 {
		t.Skipf("the %d-byte payload limit is too small for a JSON string", limit)
	}
	accepted := envelope(uuid.New())
	accepted.Payload = jsonStringPayload(limit)
	if err := tr.Publish(context.Background(), queue, accepted, 0); err != nil {
		t.Fatalf("Publish of a payload at the %d-byte limit: %v", limit, err)
	}
	delivery := receive(t, tr, leaseDuration)
	if delivery.Envelope.ID != accepted.ID {
		t.Fatalf("delivery = %s, want %s", delivery.Envelope.ID, accepted.ID)
	}
	if err := tr.Ack(context.Background(), delivery.Lease); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	refused := envelope(uuid.New())
	refused.Payload = jsonStringPayload(limit + 1)
	if err := tr.Publish(context.Background(), queue, refused, 0); err == nil {
		t.Errorf("Publish of a payload one byte over the %d-byte limit returned nil", limit)
	}
	expectTimeout(t, tr)
}

// testCancelAroundArrival catches a transport that takes a message and then
// loses it when it notices a cancellation. The first tries cancel just before
// the publish. The others publish first and cancel 0 ms to 48 ms later, in
// steps of 2 ms. A transport that needs about 5 ms or more between taking a
// message and noticing the cancel is caught reliably. A window of 1 ms or less
// is caught only by luck.
func testCancelAroundArrival(t *testing.T, tr staffetta.Transport, tc TimeControl) {
	const earlyTries = 4
	for range earlyTries {
		cancelledReceive(t, tr, tc, "cancel before the publish", func(id uuid.UUID, cancel func()) {
			cancel()
			publish(t, tr, id, 0)
		})
	}
	for wait := time.Duration(0); wait <= 48*time.Millisecond; wait += 2 * time.Millisecond {
		label := fmt.Sprintf("cancel %v after the publish", wait)
		cancelledReceive(t, tr, tc, label, func(id uuid.UUID, cancel func()) {
			publish(t, tr, id, 0)
			time.Sleep(wait)
			cancel()
		})
	}
}

// cancelledReceive starts a Receive and lets act publish a message and cancel.
// Receive may return the message or context.Canceled, whatever the order was,
// because a transport can already be taking the message when the cancel comes.
// After context.Canceled the next Receive must get the message. The cancelled
// Receive asks for a lease of longWait and the next one waits half of that, so
// a lost message cannot come back in time to hide the loss.
func cancelledReceive(t *testing.T, tr staffetta.Transport, tc TimeControl, label string, act func(id uuid.UUID, cancel func())) {
	t.Helper()
	type result struct {
		err      error
		delivery staffetta.Delivery
	}
	id := uuid.New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	results := make(chan result, 1)
	go func() {
		delivery, err := tr.Receive(ctx, queue, longWait)
		results <- result{delivery: delivery, err: err}
	}()
	tc.Wait()
	act(id, cancel)
	got := <-results
	if errors.Is(got.err, context.Canceled) {
		got.delivery, got.err = receiveWithin(t, tr, queue, leaseDuration, longWait/2)
		if got.err != nil {
			t.Fatalf("%s: the cancelled Receive lost the message: %v", label, got.err)
		}
	}
	if got.err != nil {
		t.Fatalf("%s: Receive error = %v, want nil or context.Canceled", label, got.err)
	}
	if got.delivery.Envelope.ID != id {
		t.Fatalf("%s: delivery = %s, want %s", label, got.delivery.Envelope.ID, id)
	}
	if err := tr.Ack(context.Background(), got.delivery.Lease); err != nil {
		t.Fatalf("%s: Ack: %v", label, err)
	}
	expectTimeout(t, tr)
}

func testStaleLeases(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	caps := tr.Capabilities()
	id := uuid.New()
	publish(t, tr, id, 0)
	first := receive(t, tr, leaseDuration)
	time.Sleep(afterLease)
	second := receive(t, tr, leaseDuration)
	if second.Lease == first.Lease {
		t.Fatal("redelivery reused the lease token")
	}
	for name, call := range map[string]func() error{
		"Ack":        func() error { return tr.Ack(context.Background(), first.Lease) },
		"Retry":      func() error { return tr.Retry(context.Background(), first.Lease, 0) },
		"DeadLetter": func() error { return tr.DeadLetter(context.Background(), first.Lease, staffetta.ReasonAttempts) },
	} {
		if err := call(); !errors.Is(err, staffetta.ErrLeaseLost) {
			t.Errorf("%s with stale lease = %v, want ErrLeaseLost", name, err)
		}
	}
	if caps.LeaseExtension {
		if _, err := tr.Extend(context.Background(), first.Lease, leaseDuration); !errors.Is(err, staffetta.ErrLeaseLost) {
			t.Errorf("Extend with stale lease = %v, want ErrLeaseLost", err)
		}
	}
	unknown := staffetta.Lease{Token: "not-a-real-lease"}
	if err := tr.Ack(context.Background(), unknown); !errors.Is(err, staffetta.ErrLeaseLost) {
		t.Errorf("Ack unknown lease = %v, want ErrLeaseLost", err)
	}
	if caps.LeaseExtension {
		expires, err := tr.Extend(context.Background(), second.Lease, leaseDuration)
		if err != nil || !expires.After(time.Now()) {
			t.Errorf("Extend current lease = %v, %v", expires, err)
		}
	}
	if err := tr.Ack(context.Background(), second.Lease); err != nil {
		t.Errorf("Ack current lease = %v", err)
	}
}

func testContents(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	sent := envelope(uuid.New())
	sent.Version = 3
	sent.CausationID = uuid.New()
	sent.CorrelationID = uuid.New()
	sent.TraceContext = map[string]string{"traceparent": "00-trace"}
	sent.Payload = []byte(`{"email":"a@example.com"}`)
	want := sent
	want.Headers = maps.Clone(sent.Headers)
	want.TraceContext = maps.Clone(sent.TraceContext)
	want.Payload = slices.Clone(sent.Payload)
	if err := tr.Publish(context.Background(), queue, sent, 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// The sender may reuse its values after Publish.
	sent.Headers["tenant"] = "changed"
	sent.TraceContext["traceparent"] = "changed"
	sent.Payload[0] = 'X'

	first := receive(t, tr, leaseDuration)
	checkContents(t, "first delivery", first.Envelope, want)
	if len(first.Envelope.Payload) > 0 {
		first.Envelope.Payload[0] = 'Y'
	}
	if first.Envelope.Headers != nil {
		first.Envelope.Headers["tenant"] = "changed"
	}
	if first.Envelope.TraceContext != nil {
		first.Envelope.TraceContext["traceparent"] = "changed"
	}
	if err := tr.Retry(context.Background(), first.Lease, 0); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	second := receive(t, tr, leaseDuration)
	checkContents(t, "second delivery", second.Envelope, want)
	if err := tr.Ack(context.Background(), second.Lease); err != nil {
		t.Errorf("Ack: %v", err)
	}
}

// checkContents names the fields that differ. It does not print their values.
func checkContents(t *testing.T, label string, got, want staffetta.Envelope) {
	t.Helper()
	for field, same := range map[string]bool{
		"ID":            got.ID == want.ID,
		"Name":          got.Name == want.Name,
		"Version":       got.Version == want.Version,
		"CorrelationID": got.CorrelationID == want.CorrelationID,
		"CausationID":   got.CausationID == want.CausationID,
		"ContentType":   got.ContentType == want.ContentType,
		// A database may store microseconds.
		"CreatedAt":    got.CreatedAt.Sub(want.CreatedAt).Abs() < time.Millisecond,
		"Headers":      maps.Equal(got.Headers, want.Headers),
		"TraceContext": maps.Equal(got.TraceContext, want.TraceContext),
		"Payload":      bytes.Equal(got.Payload, want.Payload),
	} {
		if !same {
			t.Errorf("%s changed the envelope's %s", label, field)
		}
	}
}

func testExtend(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	if !tr.Capabilities().LeaseExtension {
		t.Skip("the transport cannot extend a lease")
	}
	publish(t, tr, uuid.New(), 0)
	delivery := receive(t, tr, leaseDuration)
	if _, err := tr.Extend(context.Background(), delivery.Lease, longWait); err != nil {
		t.Fatalf("Extend: %v", err)
	}
	time.Sleep(afterLease)
	expectTimeout(t, tr)
	if err := tr.Ack(context.Background(), delivery.Lease); err != nil {
		t.Errorf("Ack inside the extended lease = %v", err)
	}
}

func testShortenLease(t *testing.T, tr staffetta.Transport, tc TimeControl) {
	if !tr.Capabilities().LeaseExtension {
		t.Skip("the transport cannot extend a lease")
	}
	id := uuid.New()
	publish(t, tr, id, 0)
	first := receive(t, tr, longWait)

	ctx, cancel := context.WithTimeout(t.Context(), longWait/2)
	defer cancel()
	type result struct {
		err error
		at  time.Time
		staffetta.Delivery
	}
	results := make(chan result, 1)
	go func() {
		delivery, err := tr.Receive(ctx, queue, longWait)
		results <- result{at: time.Now(), Delivery: delivery, err: err}
	}()
	tc.Wait()
	before := time.Now()
	if _, err := tr.Extend(t.Context(), first.Lease, delayDuration); err != nil {
		t.Fatalf("shorten lease: %v", err)
	}
	got := <-results
	if got.err != nil {
		t.Fatalf("waiting Receive did not see the shortened lease: %v", got.err)
	}
	if got.at.Sub(before) < delayDuration-shortWait {
		t.Error("redelivery came before the shortened lease expired")
	}
	if got.Envelope.ID != id || got.Envelope.Attempt != 2 || got.Lease == first.Lease {
		t.Errorf("redelivery = %+v, want the same message on attempt 2 with a new lease", got.Delivery)
	}
	if err := tr.Ack(t.Context(), got.Lease); err != nil {
		t.Errorf("Ack: %v", err)
	}
}

// testDuplicateID accepts both honest answers to a repeated ID: refuse it, or
// deliver both messages. Replacing or dropping one silently fails.
func testDuplicateID(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	id := uuid.New()
	publish(t, tr, id, 0)
	first := receive(t, tr, longWait)
	want := 1
	if err := tr.Publish(context.Background(), queue, envelope(id), 0); err == nil {
		want = 2
	} else if !errors.Is(err, staffetta.ErrDuplicateMessage) {
		t.Errorf("Publish with a repeated ID = %v, want nil or ErrDuplicateMessage", err)
	}
	if err := tr.Ack(context.Background(), first.Lease); err != nil {
		t.Errorf("Ack first: %v", err)
	}
	for range want - 1 {
		next := receive(t, tr, longWait)
		if err := tr.Ack(context.Background(), next.Lease); err != nil {
			t.Errorf("Ack second: %v", err)
		}
	}
	expectTimeout(t, tr)
}

func testRetryAndAttempts(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	id := uuid.New()
	publish(t, tr, id, 0)
	first := receive(t, tr, leaseDuration)
	if first.Envelope.Attempt != 1 {
		t.Fatalf("first attempt = %d, want 1", first.Envelope.Attempt)
	}
	if err := tr.Retry(context.Background(), first.Lease, -time.Second); err == nil {
		t.Error("Retry with negative delay returned nil")
	}
	if err := tr.Retry(context.Background(), first.Lease, 0); err != nil {
		t.Fatalf("Retry immediate: %v", err)
	}
	second := receive(t, tr, leaseDuration)
	if second.Envelope.ID != id || second.Envelope.Attempt != 2 {
		t.Fatalf("second attempt = %+v", second)
	}
	if err := tr.Retry(context.Background(), second.Lease, delayDuration); err != nil {
		t.Fatalf("Retry delayed: %v", err)
	}
	expectTimeout(t, tr)
	time.Sleep(afterDelay)
	third := receive(t, tr, leaseDuration)
	if third.Envelope.ID != id || third.Envelope.Attempt != 3 {
		t.Fatalf("third attempt = %+v", third)
	}
	if err := tr.Ack(context.Background(), third.Lease); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

func testDelay(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	caps := tr.Capabilities()
	id := uuid.New()
	if err := tr.Publish(context.Background(), queue, envelope(id), -time.Second); err == nil {
		t.Error("Publish with negative delay returned nil")
	}
	if !caps.DelayedDelivery {
		if err := tr.Publish(context.Background(), queue, envelope(id), delayDuration); err == nil {
			t.Error("Publish with a positive delay returned nil, want an error when DelayedDelivery is false")
		}
		expectTimeout(t, tr)
		return
	}
	publish(t, tr, id, delayDuration)
	expectTimeout(t, tr)
	time.Sleep(afterDelay)
	delivery := receive(t, tr, leaseDuration)
	if delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 {
		t.Fatalf("delayed delivery = %+v", delivery)
	}
	if err := tr.Ack(context.Background(), delivery.Lease); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

func testDeadLetters(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	id := uuid.New()
	publish(t, tr, id, 0)
	delivery := receive(t, tr, leaseDuration)
	if err := tr.DeadLetter(context.Background(), delivery.Lease, staffetta.ReasonPermanent); err != nil {
		t.Fatalf("DeadLetter: %v", err)
	}
	expectTimeout(t, tr)
	time.Sleep(afterLease)
	expectTimeout(t, tr)
	if err := tr.Ack(context.Background(), delivery.Lease); !errors.Is(err, staffetta.ErrLeaseLost) {
		t.Errorf("Ack after DeadLetter = %v, want ErrLeaseLost", err)
	}
	nextID := uuid.New()
	publish(t, tr, nextID, 0)
	next := receive(t, tr, leaseDuration)
	if next.Envelope.ID != nextID {
		t.Errorf("next delivery = %+v", next.Envelope)
	}
	if err := tr.Ack(context.Background(), next.Lease); err != nil {
		t.Errorf("Ack next: %v", err)
	}
}

func testCancellation(t *testing.T, tr staffetta.Transport, tc TimeControl) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := tr.Receive(ctx, queue, leaseDuration); !errors.Is(err, context.Canceled) {
		t.Errorf("Receive with cancelled context = %v, want Canceled", err)
	}
	blocked, stop := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	go func() {
		_, err := tr.Receive(blocked, queue, leaseDuration)
		errs <- err
	}()
	tc.Wait()
	stop()
	if err := <-errs; !errors.Is(err, context.Canceled) {
		t.Errorf("blocked Receive after cancellation = %v, want Canceled", err)
	}
	id := uuid.New()
	publish(t, tr, id, 0)
	delivery := receive(t, tr, leaseDuration)
	if delivery.Envelope.ID != id {
		t.Errorf("delivery after cancellation = %+v", delivery.Envelope)
	}
	if err := tr.Ack(context.Background(), delivery.Lease); err != nil {
		t.Errorf("Ack: %v", err)
	}
}

func testClosing(t *testing.T, tr staffetta.Transport, tc TimeControl) {
	caps := tr.Capabilities()
	errs := make(chan error, 1)
	go func() {
		_, err := tr.Receive(context.Background(), queue, leaseDuration)
		errs <- err
	}()
	tc.Wait()
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := <-errs; !errors.Is(err, staffetta.ErrClosed) {
		t.Errorf("blocked Receive after Close = %v, want ErrClosed", err)
	}
	if err := tr.Close(); err != nil {
		t.Errorf("second Close = %v", err)
	}
	lease := staffetta.Lease{Token: "closed"}
	if err := tr.Publish(context.Background(), queue, envelope(uuid.New()), 0); !errors.Is(err, staffetta.ErrClosed) {
		t.Errorf("Publish after Close = %v", err)
	}
	if _, err := tr.Receive(context.Background(), queue, leaseDuration); !errors.Is(err, staffetta.ErrClosed) {
		t.Errorf("Receive after Close = %v", err)
	}
	if caps.LeaseExtension {
		if _, err := tr.Extend(context.Background(), lease, leaseDuration); !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("Extend after Close = %v", err)
		}
	}
	if err := tr.Ack(context.Background(), lease); !errors.Is(err, staffetta.ErrClosed) {
		t.Errorf("Ack after Close = %v", err)
	}
	if err := tr.Retry(context.Background(), lease, 0); !errors.Is(err, staffetta.ErrClosed) {
		t.Errorf("Retry after Close = %v", err)
	}
	if err := tr.DeadLetter(context.Background(), lease, staffetta.ReasonAttempts); !errors.Is(err, staffetta.ErrClosed) {
		t.Errorf("DeadLetter after Close = %v", err)
	}
}

func testConcurrentReceivers(t *testing.T, tr staffetta.Transport, _ TimeControl) {
	const count = 4
	want := make(map[uuid.UUID]struct{}, count)
	for range count {
		id := uuid.New()
		want[id] = struct{}{}
		publish(t, tr, id, 0)
	}
	var wg sync.WaitGroup
	results := make(chan staffetta.Delivery, count)
	errs := make(chan error, count)
	for range count {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), longWait)
			defer cancel()
			delivery, err := tr.Receive(ctx, queue, leaseDuration)
			if err != nil {
				errs <- err
				return
			}
			results <- delivery
		})
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Errorf("concurrent Receive: %v", err)
	}
	seen := make(map[uuid.UUID]struct{}, count)
	for delivery := range results {
		if _, ok := want[delivery.Envelope.ID]; !ok {
			t.Errorf("unexpected message delivered: %s", delivery.Envelope.ID)
		}
		if _, duplicate := seen[delivery.Envelope.ID]; duplicate {
			t.Errorf("message delivered twice: %s", delivery.Envelope.ID)
		}
		seen[delivery.Envelope.ID] = struct{}{}
		if delivery.Envelope.Attempt != 1 {
			t.Errorf("concurrent delivery attempt = %d, want 1", delivery.Envelope.Attempt)
		}
		if err := tr.Ack(context.Background(), delivery.Lease); err != nil {
			t.Errorf("Ack: %v", err)
		}
	}
	if len(seen) != count {
		t.Errorf("delivered %d distinct messages, want %d", len(seen), count)
	}
	expectTimeout(t, tr)
}
