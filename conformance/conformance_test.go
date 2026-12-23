package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/memory"
)

type brokenTransport struct {
	items  []staffetta.Envelope
	mu     sync.Mutex
	closed bool
}

func (b *brokenTransport) Publish(_ context.Context, _ string, e staffetta.Envelope, _ time.Duration) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return staffetta.ErrClosed
	}
	b.items = append(b.items, e)
	return nil
}

func (b *brokenTransport) Receive(ctx context.Context, queue string, _ time.Duration) (staffetta.Delivery, error) {
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return staffetta.Delivery{}, staffetta.ErrClosed
		}
		if len(b.items) > 0 {
			e := b.items[0]
			b.items = b.items[1:]
			e.Attempt++
			b.mu.Unlock()
			return staffetta.Delivery{Envelope: e, Lease: staffetta.Lease{Token: "constant"}, Queue: queue}, nil
		}
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return staffetta.Delivery{}, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (b *brokenTransport) Extend(context.Context, staffetta.Lease, time.Duration) (time.Time, error) {
	return time.Now(), nil
}
func (b *brokenTransport) Ack(context.Context, staffetta.Lease) error { return nil }
func (b *brokenTransport) Retry(context.Context, staffetta.Lease, time.Duration) error {
	return nil
}

func (b *brokenTransport) DeadLetter(context.Context, staffetta.Lease, staffetta.Reason) error {
	return nil
}

func (b *brokenTransport) Capabilities() staffetta.Capabilities {
	return staffetta.Capabilities{LeaseExtension: true, DelayedDelivery: true}
}

func (b *brokenTransport) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

// corruptingTransport drops the headers and changes the payload.
type corruptingTransport struct{ staffetta.Transport }

func (c corruptingTransport) Publish(ctx context.Context, queue string, e staffetta.Envelope, delay time.Duration) error {
	e.Headers = nil
	e.Payload = []byte("[]")
	return c.Transport.Publish(ctx, queue, e, delay)
}

// idleExtendTransport reports a longer lease without extending it.
type idleExtendTransport struct{ staffetta.Transport }

func (i idleExtendTransport) Extend(ctx context.Context, lease staffetta.Lease, d time.Duration) (time.Time, error) {
	if _, err := i.Transport.Extend(ctx, lease, leaseDuration); err != nil {
		return time.Time{}, err
	}
	return time.Now().Add(d), nil
}

// forgetfulTransport accepts a repeated ID and then loses the message.
type forgetfulTransport struct{ staffetta.Transport }

func (f forgetfulTransport) Publish(ctx context.Context, queue string, e staffetta.Envelope, delay time.Duration) error {
	err := f.Transport.Publish(ctx, queue, e, delay)
	if errors.Is(err, staffetta.ErrDuplicateMessage) {
		return nil
	}
	return err
}

// noExtensionTransport reports that it cannot extend leases and refuses Extend.
type noExtensionTransport struct{ staffetta.Transport }

func (n noExtensionTransport) Capabilities() staffetta.Capabilities {
	caps := n.Transport.Capabilities()
	caps.LeaseExtension = false
	return caps
}

func (n noExtensionTransport) Extend(context.Context, staffetta.Lease, time.Duration) (time.Time, error) {
	return time.Time{}, errors.New("lease extension is not supported")
}

// noDelayedPublishTransport supports Retry delays but refuses Publish delays.
type noDelayedPublishTransport struct{ staffetta.Transport }

func (n noDelayedPublishTransport) Capabilities() staffetta.Capabilities {
	caps := n.Transport.Capabilities()
	caps.DelayedDelivery = false
	return caps
}

func (n noDelayedPublishTransport) Publish(ctx context.Context, queue string, e staffetta.Envelope, delay time.Duration) error {
	if delay > 0 {
		return errors.New("delayed publish is not supported")
	}
	return n.Transport.Publish(ctx, queue, e, delay)
}

// slowTransport adds the same delay after every transport call.
type slowTransport struct{ staffetta.Transport }

const slowCall = 40 * time.Millisecond

func (s slowTransport) Capabilities() staffetta.Capabilities {
	caps := s.Transport.Capabilities()
	time.Sleep(slowCall)
	return caps
}

func (s slowTransport) Publish(ctx context.Context, queue string, e staffetta.Envelope, delay time.Duration) error {
	err := s.Transport.Publish(ctx, queue, e, delay)
	time.Sleep(slowCall)
	return err
}

func (s slowTransport) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error) {
	delivery, err := s.Transport.Receive(ctx, queue, lease)
	time.Sleep(slowCall)
	return delivery, err
}

func (s slowTransport) Extend(ctx context.Context, lease staffetta.Lease, d time.Duration) (time.Time, error) {
	expires, err := s.Transport.Extend(ctx, lease, d)
	time.Sleep(slowCall)
	return expires, err
}

func (s slowTransport) Ack(ctx context.Context, lease staffetta.Lease) error {
	err := s.Transport.Ack(ctx, lease)
	time.Sleep(slowCall)
	return err
}

func (s slowTransport) Retry(ctx context.Context, lease staffetta.Lease, delay time.Duration) error {
	err := s.Transport.Retry(ctx, lease, delay)
	time.Sleep(slowCall)
	return err
}

func (s slowTransport) DeadLetter(ctx context.Context, lease staffetta.Lease, reason staffetta.Reason) error {
	err := s.Transport.DeadLetter(ctx, lease, reason)
	time.Sleep(slowCall)
	return err
}

func (s slowTransport) Close() error {
	err := s.Transport.Close()
	time.Sleep(slowCall)
	return err
}

// queueBlindTransport ignores the queue name when receiving.
type queueBlindTransport struct{ staffetta.Transport }

func (q queueBlindTransport) Receive(ctx context.Context, _ string, lease time.Duration) (staffetta.Delivery, error) {
	return q.Transport.Receive(ctx, queue, lease)
}

// oversizeTransport advertises a smaller payload limit than it enforces.
type oversizeTransport struct {
	staffetta.Transport
	limit int
}

func (o oversizeTransport) Capabilities() staffetta.Capabilities {
	caps := o.Transport.Capabilities()
	caps.MaxPayloadBytes = o.limit
	return caps
}

// jsonOnlyTransport refuses payloads that are not valid JSON, like a database
// JSON column.
type jsonOnlyTransport struct{ staffetta.Transport }

func (j jsonOnlyTransport) Publish(ctx context.Context, queue string, e staffetta.Envelope, delay time.Duration) error {
	if !json.Valid(e.Payload) {
		return errors.New("payload is not valid JSON")
	}
	return j.Transport.Publish(ctx, queue, e, delay)
}

// cancelDroppingTransport loses a message that is ready when a Receive is
// canceled at about the same moment.
type cancelDroppingTransport struct{ staffetta.Transport }

func (c cancelDroppingTransport) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error) {
	delivery, err := c.Transport.Receive(ctx, queue, lease)
	if err != nil && errors.Is(err, context.Canceled) {
		probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 100*time.Millisecond)
		defer cancel()
		if stolen, stealErr := c.Transport.Receive(probeCtx, queue, lease); stealErr == nil {
			_ = c.Ack(context.WithoutCancel(ctx), stolen.Lease)
		}
	}
	return delivery, err
}

// cancelAfterTakeTransport takes a message, waits briefly, and then checks
// its context. With giveBack false it models an adapter that loses a taken
// message when the cancel arrives before it finishes; with giveBack true it
// returns the message for another delivery.
type cancelAfterTakeTransport struct {
	staffetta.Transport
	giveBack bool
}

func (c cancelAfterTakeTransport) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error) {
	delivery, err := c.Transport.Receive(ctx, queue, lease)
	if err != nil {
		return delivery, err
	}
	time.Sleep(5 * time.Millisecond)
	if ctx.Err() != nil {
		if c.giveBack {
			if retryErr := c.Retry(context.WithoutCancel(ctx), delivery.Lease, 0); retryErr != nil {
				return staffetta.Delivery{}, retryErr
			}
		}
		return staffetta.Delivery{}, ctx.Err()
	}
	return delivery, nil
}

// pollingTransport checks its context only between polls. A poll that is under
// way when the cancel arrives still finishes, and its message is delivered.
type pollingTransport struct{ staffetta.Transport }

func (p pollingTransport) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error) {
	for {
		if err := ctx.Err(); err != nil {
			return staffetta.Delivery{}, err
		}
		time.Sleep(3 * time.Millisecond)
		poll, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Millisecond)
		delivery, err := p.Transport.Receive(poll, queue, lease)
		stop()
		if !errors.Is(err, context.DeadlineExceeded) {
			return delivery, err
		}
	}
}

func TestPollingTransportPassesConformance(t *testing.T) {
	t.Parallel()

	for _, candidate := range conformanceClocks {
		t.Run(candidate.name, func(t *testing.T) {
			t.Parallel()
			Run(t, func() staffetta.Transport {
				return pollingTransport{memory.New(memory.Options{MaxMessages: 100})}
			}, candidate.clock)
		})
	}
}

func TestNoExtensionTransportPassesConformance(t *testing.T) {
	t.Parallel()

	Run(t, func() staffetta.Transport {
		return noExtensionTransport{memory.New(memory.Options{MaxMessages: 100})}
	}, Synctest{})
}

func TestNoDelayedPublishTransportPassesConformance(t *testing.T) {
	t.Parallel()

	Run(t, func() staffetta.Transport {
		return noDelayedPublishTransport{memory.New(memory.Options{MaxMessages: 100})}
	}, Synctest{})
}

func TestJSONOnlyTransportPassesConformance(t *testing.T) {
	t.Parallel()

	Run(t, func() staffetta.Transport {
		return jsonOnlyTransport{memory.New(memory.Options{MaxMessages: 100})}
	}, Synctest{})
}

// trackingTransport records when a scenario starts, calls into it, and closes
// it, so a test can tell whether the scenario ran after Run returned.
type trackingTransport struct {
	staffetta.Transport
	returned *atomic.Bool
	late     *atomic.Bool
	opened   *atomic.Int32
	closed   *atomic.Int32
	done     *atomic.Bool
}

func (t trackingTransport) mark() {
	if t.returned.Load() {
		t.late.Store(true)
	}
}

func (t trackingTransport) Publish(ctx context.Context, queue string, e staffetta.Envelope, delay time.Duration) error {
	t.mark()
	return t.Transport.Publish(ctx, queue, e, delay)
}

func (t trackingTransport) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error) {
	t.mark()
	return t.Transport.Receive(ctx, queue, lease)
}

func (t trackingTransport) Extend(ctx context.Context, lease staffetta.Lease, d time.Duration) (time.Time, error) {
	t.mark()
	return t.Transport.Extend(ctx, lease, d)
}

func (t trackingTransport) Ack(ctx context.Context, lease staffetta.Lease) error {
	t.mark()
	return t.Transport.Ack(ctx, lease)
}

func (t trackingTransport) Retry(ctx context.Context, lease staffetta.Lease, delay time.Duration) error {
	t.mark()
	return t.Transport.Retry(ctx, lease, delay)
}

func (t trackingTransport) DeadLetter(ctx context.Context, lease staffetta.Lease, reason staffetta.Reason) error {
	t.mark()
	return t.Transport.DeadLetter(ctx, lease, reason)
}

func (t trackingTransport) Capabilities() staffetta.Capabilities {
	t.mark()
	return t.Transport.Capabilities()
}

func (t trackingTransport) Close() error {
	t.mark()
	if t.done.CompareAndSwap(false, true) {
		t.closed.Add(1)
	}
	return t.Transport.Close()
}

func TestRunReturnsOnlyAfterScenariosFinish(t *testing.T) {
	t.Parallel()

	for name, clock := range map[string]TimeControl{
		"synctest":  Synctest{},
		"real time": RealTime{},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var returned atomic.Bool
			var late atomic.Bool
			var opened atomic.Int32
			var closed atomic.Int32
			t.Cleanup(func() {
				if late.Load() {
					t.Error("a factory call or transport call ran after Run returned")
				}
			})
			func() {
				defer returned.Store(true)
				Run(t, func() staffetta.Transport {
					if returned.Load() {
						late.Store(true)
					}
					opened.Add(1)
					return trackingTransport{
						Transport: memory.New(memory.Options{}),
						returned:  &returned,
						late:      &late,
						opened:    &opened,
						closed:    &closed,
						done:      new(atomic.Bool),
					}
				}, clock)
			}()
			if opened.Load() == 0 {
				t.Fatal("Run returned before any scenario called the factory")
			}
			if opened.Load() != closed.Load() {
				t.Fatalf("Run returned with %d scenarios opened and %d closed", opened.Load(), closed.Load())
			}
		})
	}
}

func TestSlowTransportPassesConformanceRealClock(t *testing.T) {
	t.Parallel()

	Run(t, func() staffetta.Transport {
		return slowTransport{memory.New(memory.Options{MaxMessages: 100})}
	}, RealTime{})
}

var conformanceClocks = []struct {
	clock TimeControl
	name  string
}{
	{name: "synctest", clock: Synctest{}},
	{name: "real_time", clock: RealTime{}},
}

func TestCancelAfterTakeGiveBackTransportPassesConformance(t *testing.T) {
	t.Parallel()

	for _, candidate := range conformanceClocks {
		t.Run(candidate.name, func(t *testing.T) {
			t.Parallel()
			Run(t, func() staffetta.Transport {
				return cancelAfterTakeTransport{
					Transport: memory.New(memory.Options{MaxMessages: 100}),
					giveBack:  true,
				}
			}, candidate.clock)
		})
	}
}

func TestBrokenTransportFailsSuite(t *testing.T) {
	broken := map[string]Factory{
		"no leases":      func() staffetta.Transport { return &brokenTransport{} },
		"corrupts":       func() staffetta.Transport { return corruptingTransport{memory.New(memory.Options{})} },
		"idle extend":    func() staffetta.Transport { return idleExtendTransport{memory.New(memory.Options{})} },
		"loses repeated": func() staffetta.Transport { return forgetfulTransport{memory.New(memory.Options{})} },
		"ignores queue":  func() staffetta.Transport { return queueBlindTransport{memory.New(memory.Options{})} },
		"accepts oversize": func() staffetta.Transport {
			return oversizeTransport{Transport: memory.New(memory.Options{}), limit: 64}
		},
		"loses cancels": func() staffetta.Transport { return cancelDroppingTransport{memory.New(memory.Options{})} },
		"loses taken cancels": func() staffetta.Transport {
			return cancelAfterTakeTransport{Transport: memory.New(memory.Options{}), giveBack: false}
		},
	}
	if name := os.Getenv("STAFFETTA_CONFORMANCE_BROKEN"); name != "" {
		for _, candidate := range conformanceClocks {
			t.Run(candidate.name, func(t *testing.T) {
				Run(t, broken[name], candidate.clock)
			})
		}
		return
	}
	for name := range broken {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command(os.Args[0], "-test.run=^TestBrokenTransportFailsSuite$")
			cmd.Env = append(os.Environ(), "STAFFETTA_CONFORMANCE_BROKEN="+name)
			output, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("conformance suite passed a deliberately broken transport: %s", output)
			}
			for _, candidate := range conformanceClocks {
				marker := []byte("--- FAIL: TestBrokenTransportFailsSuite/" + candidate.name)
				if !bytes.Contains(output, marker) {
					t.Errorf("the suite did not fail the broken transport with %s: %s", candidate.name, output)
				}
			}
		})
	}
}
