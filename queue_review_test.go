package staffetta

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"
)

func reviewEventBus(t *testing.T, subscribers ...func(context.Context, reviewJob) error) (*Bus, Envelope) {
	t.Helper()
	event := Event[reviewJob]("review.done", 1).OnQueue("reviews")
	builder := NewBuilder()
	for _, subscriber := range subscribers {
		builder.Subscribe(event, subscriber)
	}
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	envelope, err := NewEventEnvelope(event, reviewJob{Label: "x"}, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewEventEnvelope: %v", err)
	}
	return bus, envelope
}

type reviewJob struct{ Label string }

func TestProcessRunsOtherSubscribersAfterPanic(t *testing.T) {
	t.Parallel()

	var ran []string
	note := func(name string) func(context.Context, reviewJob) error {
		return func(context.Context, reviewJob) error {
			ran = append(ran, name)
			return nil
		}
	}
	bus, envelope := reviewEventBus(t,
		note("first"),
		func(context.Context, reviewJob) error { panic("boom") },
		note("third"),
		note("fourth"),
	)
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = bus.Process(t.Context(), envelope, nil)
	}()
	if recovered != "boom" {
		t.Errorf("recovered %v, want the subscriber's panic", recovered)
	}
	if want := []string{"first", "third", "fourth"}; !slices.Equal(ran, want) {
		t.Errorf("subscribers that ran = %v, want %v", ran, want)
	}
}

func TestEventIsPermanentOnlyWhenEveryFailureIs(t *testing.T) {
	t.Parallel()

	fail := func(err error) func(context.Context, reviewJob) error {
		return func(context.Context, reviewJob) error { return err }
	}
	permanent := Permanent(errors.New("bad address"))
	temporary := errors.New("try later")
	for name, testCase := range map[string]struct {
		failures []error
		want     bool
	}{
		"all permanent":            {[]error{permanent, permanent}, true},
		"permanent and success":    {[]error{permanent, nil}, true},
		"permanent and temporary":  {[]error{permanent, temporary}, false},
		"temporary and permanent":  {[]error{temporary, permanent}, false},
		"subscriber's own joining": {[]error{errors.Join(temporary, permanent)}, true},
	} {
		subscribers := make([]func(context.Context, reviewJob) error, 0, len(testCase.failures))
		for _, failure := range testCase.failures {
			subscribers = append(subscribers, fail(failure))
		}
		bus, envelope := reviewEventBus(t, subscribers...)
		event := Event[reviewJob]("review.done", 1).OnQueue("reviews")
		for operation, err := range map[string]error{
			"Publish": bus.Publish(t.Context(), event, reviewJob{}),
			"Process": bus.Process(t.Context(), envelope, nil),
		} {
			if got := IsPermanent(err); got != testCase.want {
				t.Errorf("%s/%s: IsPermanent = %v, want %v", name, operation, got, testCase.want)
			}
		}
	}
}

type lastSentTransport struct {
	Transport
	sent Envelope
}

func (c *lastSentTransport) Capabilities() Capabilities { return Capabilities{} }

func (c *lastSentTransport) Publish(_ context.Context, _ string, e Envelope, _ time.Duration) error {
	c.sent = e
	return nil
}

func TestNestedSendStartsCorrelationWhenMissing(t *testing.T) {
	t.Parallel()

	transport := &lastSentTransport{}
	sender, err := NewSender(transport, EnvelopeOptions{})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	parent := uuid.New()
	ctx := withMessageInfo(t.Context(), MessageInfo{ID: parent})
	if _, err := sender.SendEvent(ctx, Event[reviewJob]("review.done", 1).OnQueue("reviews"), reviewJob{}, SendOptions{}); err != nil {
		t.Fatalf("SendEvent: %v", err)
	}
	if transport.sent.CorrelationID != parent || transport.sent.CausationID != parent {
		t.Errorf("correlation %s, causation %s, want both %s", transport.sent.CorrelationID, transport.sent.CausationID, parent)
	}
}

func TestDispatchNamesTheQueueThatDiffers(t *testing.T) {
	t.Parallel()

	contract := Command[reviewJob, bool]("review.run", 1)
	builder := NewBuilder()
	builder.Register(contract.OnQueue("reviews"), func(context.Context, reviewJob) (bool, error) { return true, nil })
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	_, err = bus.Dispatch(t.Context(), contract, reviewJob{})
	if err == nil || !strings.Contains(err.Error(), "OnQueue") || !strings.Contains(err.Error(), "reviews") {
		t.Errorf("Dispatch without the queue = %v, want an error that names it", err)
	}
}
