package staffetta

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"
)

type captureTransport struct {
	publishErr error
	published  []publishedMessage
	closed     bool
}

type publishedMessage struct {
	queue    string
	envelope Envelope
	delay    time.Duration
}

func (c *captureTransport) Publish(_ context.Context, queue string, envelope Envelope, delay time.Duration) error {
	if c.publishErr != nil {
		return c.publishErr
	}
	c.published = append(c.published, publishedMessage{queue: queue, envelope: envelope, delay: delay})
	return nil
}

func (c *captureTransport) Receive(context.Context, string, time.Duration) (Delivery, error) {
	return Delivery{}, errors.New("not used")
}

func (c *captureTransport) Extend(context.Context, Lease, time.Duration) (time.Time, error) {
	return time.Time{}, errors.New("not used")
}
func (c *captureTransport) Ack(context.Context, Lease) error { return errors.New("not used") }
func (c *captureTransport) Retry(context.Context, Lease, time.Duration) error {
	return errors.New("not used")
}

func (c *captureTransport) DeadLetter(context.Context, Lease, Reason) error {
	return errors.New("not used")
}

func (c *captureTransport) Capabilities() Capabilities {
	return Capabilities{LeaseExtension: true, DelayedDelivery: true}
}
func (c *captureTransport) Close() error { c.closed = true; return nil }

func TestOnQueueReturnsChangedCopy(t *testing.T) {
	t.Parallel()

	command := Command[user, commandResult]("users.create", 1)
	queued := command.OnQueue("commands")
	if command.Queue() != "" || queued.Queue() != "commands" {
		t.Errorf("queues = original %q, queued %q", command.Queue(), queued.Queue())
	}
	if queued.Name() != command.Name() || queued.Version() != command.Version() || queued.Kind() != command.Kind() {
		t.Errorf("OnQueue changed the contract identity: %+v", queued)
	}
	event := Event[user]("users.changed", 1)
	queuedEvent := event.OnQueue("events")
	if event.Queue() != "" || queuedEvent.Queue() != "events" {
		t.Errorf("event queues = original %q, queued %q", event.Queue(), queuedEvent.Queue())
	}
}

func TestBuildValidatesQueues(t *testing.T) {
	t.Parallel()

	for _, queue := range []string{"Commands", "commands..emails", "commands.email-1", "commands.email:now", " ", "commands."} {
		builder := NewBuilder()
		builder.Register(Command[user, commandResult]("users.create", 1).OnQueue(queue), func(context.Context, user) (commandResult, error) {
			return commandResult{}, nil
		})
		if _, err := builder.Build(); err == nil || !strings.Contains(err.Error(), "queue") {
			t.Errorf("Build with queue %q = %v, want a queue error", queue, err)
		}
	}

	builder := NewBuilder()
	builder.Register(Query[user, commandResult]("users.get", 1).OnQueue("queries"), func(context.Context, user) (commandResult, error) {
		return commandResult{}, nil
	})
	if _, err := builder.Build(); err == nil || !strings.Contains(err.Error(), "query") {
		t.Errorf("Build with queued query = %v, want a query queue error", err)
	}

	builder = NewBuilder()
	builder.Declare(Event[user]("users.changed", 1).OnQueue("emails"))
	builder.Subscribe(Event[user]("users.changed", 1).OnQueue("audit"), ignoreEvent[user])
	if _, err := builder.Build(); err == nil || !strings.Contains(err.Error(), "queue") {
		t.Errorf("Build with two queues for one message = %v, want a queue conflict", err)
	}

	builder = NewBuilder()
	builder.Declare(Event[user]("users.changed", 1))
	builder.Subscribe(Event[user]("users.changed", 1).OnQueue("emails"), ignoreEvent[user])
	if _, err := builder.Build(); err == nil || !strings.Contains(err.Error(), "queue") {
		t.Errorf("Build with no queue and a queue for one message = %v, want a queue conflict", err)
	}
}

func TestDispatchAndPublishStayLocalWithQueue(t *testing.T) {
	t.Parallel()

	command := Command[user, commandResult]("users.create", 1).OnQueue("commands")
	event := Event[user]("users.changed", 1).OnQueue("events")
	builder := NewBuilder()
	builder.Register(command, func(_ context.Context, input user) (commandResult, error) {
		return commandResult{OK: input.Name == "Alice"}, nil
	})
	subscribed := false
	builder.Subscribe(event, func(context.Context, user) error {
		subscribed = true
		return nil
	})
	bus, err := builder.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	result, err := bus.Dispatch(t.Context(), command, user{Name: "Alice"})
	if err != nil || !result.OK {
		t.Errorf("Dispatch = %+v, %v", result, err)
	}
	if err := bus.Publish(t.Context(), event, user{Name: "Alice"}); err != nil || !subscribed {
		t.Errorf("Publish = %v, subscribed %v", err, subscribed)
	}
	descriptors := bus.Descriptors()
	queues := map[string]string{}
	for _, descriptor := range descriptors {
		queues[descriptor.Name] = descriptor.Queue
	}
	if len(descriptors) != 2 || queues["users.create"] != "commands" || queues["users.changed"] != "events" {
		t.Errorf("Descriptors queues = %+v", queues)
	}
}

func TestSenderRequiresQueueAndRejectsQuery(t *testing.T) {
	t.Parallel()

	sender, err := NewSender(&captureTransport{}, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	send := func(ctx context.Context, c Contract[user, commandResult], options SendOptions) (Receipt, error) {
		return sender.Send(ctx, c, user{Name: "Alice"}, options)
	}
	if _, sendErr := send(t.Context(), Command[user, commandResult]("users.create", 1), SendOptions{}); sendErr == nil || !strings.Contains(sendErr.Error(), "OnQueue") {
		t.Errorf("Send without queue = %v, want OnQueue guidance", sendErr)
	}
	if _, eventErr := sender.SendEvent(t.Context(), Event[user]("users.changed", 1), user{Name: "Alice"}, SendOptions{}); eventErr == nil || !strings.Contains(eventErr.Error(), "OnQueue") {
		t.Errorf("SendEvent without queue = %v, want OnQueue guidance", eventErr)
	}
	if _, queryErr := send(t.Context(), Query[user, commandResult]("users.get", 1).OnQueue("queries"), SendOptions{}); queryErr == nil || !strings.Contains(queryErr.Error(), "query") {
		t.Errorf("Send queued query = %v, want a query error", queryErr)
	}
	if _, queryErr := send(t.Context(), Query[user, commandResult]("users.get", 1), SendOptions{}); queryErr == nil || !strings.Contains(queryErr.Error(), "query") {
		t.Errorf("Send unqueued query = %v, want a query error", queryErr)
	}
	if _, delayErr := send(t.Context(), Command[user, commandResult]("users.create", 1).OnQueue("commands"), SendOptions{Delay: -time.Second}); delayErr == nil || !strings.Contains(delayErr.Error(), "delay") {
		t.Errorf("Send with negative delay = %v, want a delay error", delayErr)
	}
	if _, queueErr := send(t.Context(), Command[user, commandResult]("users.create", 1).OnQueue("Bad"), SendOptions{}); queueErr == nil || !strings.Contains(queueErr.Error(), "queue") {
		t.Errorf("Send with invalid queue = %v, want a queue error", queueErr)
	}
	closed, nilErr := NewSender(nil, DefaultEnvelopeOptions())
	if nilErr == nil || closed != nil {
		t.Errorf("NewSender(nil) = %v, %v, want an error", closed, nilErr)
	}
}

func TestSendCreatesEnvelopeAndReceipt(t *testing.T) {
	t.Parallel()

	id := uuid.MustParse("01020304-0506-0708-090a-0b0c0d0e0f10")
	fixedTime := time.Unix(1_700_000_000, 321).UTC()
	options := DefaultEnvelopeOptions()
	options.NewID = func() uuid.UUID { return id }
	options.Now = func() time.Time { return fixedTime }
	transport := &captureTransport{}
	sender, err := NewSender(transport, options)
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	headers := map[string]string{"tenant": "acme"}
	trace := map[string]string{"traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"}
	originalTrace := trace["traceparent"]
	receipt, err := sender.Send(t.Context(), Command[user, commandResult]("users.create", 1).OnQueue("commands"), user{Name: "Alice"}, SendOptions{
		Headers:      headers,
		TraceContext: trace,
		Delay:        2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if receipt.ID != id {
		t.Errorf("Receipt ID = %s, want %s", receipt.ID, id)
	}
	if len(transport.published) != 1 {
		t.Fatalf("published %d messages, want 1", len(transport.published))
	}
	published := transport.published[0]
	if published.queue != "commands" || published.delay != 2*time.Minute {
		t.Errorf("published queue/delay = %q/%s", published.queue, published.delay)
	}
	envelope := published.envelope
	if envelope.ID != id || envelope.CorrelationID != id || envelope.CausationID != uuid.Nil() {
		t.Errorf("envelope IDs = %+v", envelope)
	}
	if envelope.Name != "users.create" || envelope.Version != 1 || envelope.Attempt != 0 || envelope.ContentType != "application/json" {
		t.Errorf("envelope metadata = %+v", envelope)
	}
	if !envelope.CreatedAt.Equal(fixedTime) || string(envelope.Payload) != `{"Name":"Alice"}` {
		t.Errorf("envelope time/payload = %s %s", envelope.CreatedAt, envelope.Payload)
	}
	headers["tenant"] = "changed"
	trace["traceparent"] = "changed"
	if envelope.Headers["tenant"] != "acme" || envelope.TraceContext["traceparent"] != originalTrace {
		t.Errorf("Send did not copy send options: %+v %+v", envelope.Headers, envelope.TraceContext)
	}

	eventReceipt, err := sender.SendEvent(t.Context(), Event[user]("users.changed", 1).OnQueue("events"), user{Name: "Alice"}, SendOptions{})
	if err != nil {
		t.Fatalf("SendEvent: %v", err)
	}
	if eventReceipt.ID != id || len(transport.published) != 2 || transport.published[1].queue != "events" {
		t.Errorf("SendEvent published %+v receipt %+v", transport.published, eventReceipt)
	}
}

func TestSendUsesMessageInfoFromContext(t *testing.T) {
	t.Parallel()

	previousID := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	correlationID := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	newID := uuid.MustParse("33333333-3333-3333-3333-333333333333")
	options := DefaultEnvelopeOptions()
	options.NewID = func() uuid.UUID { return newID }
	transport := &captureTransport{}
	sender, err := NewSender(transport, options)
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	info := MessageInfo{
		ID:            previousID,
		CorrelationID: correlationID,
		Name:          "users.requested",
		Version:       1,
		Attempt:       2,
	}
	ctx := withMessageInfo(t.Context(), info)
	got, ok := MessageInfoFrom(ctx)
	if !ok || got != info {
		t.Errorf("MessageInfoFrom = %+v, %v, want %+v", got, ok, info)
	}
	if _, ok := MessageInfoFrom(t.Context()); ok {
		t.Error("MessageInfoFrom on a bare context returned true")
	}
	if _, err := sender.Send(ctx, Command[user, commandResult]("users.create", 1).OnQueue("commands"), user{Name: "Alice"}, SendOptions{}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if _, err := sender.SendEvent(ctx, Event[user]("users.changed", 1).OnQueue("events"), user{Name: "Alice"}, SendOptions{}); err != nil {
		t.Fatalf("SendEvent: %v", err)
	}
	for index, published := range transport.published {
		envelope := published.envelope
		if envelope.ID != newID || envelope.CorrelationID != correlationID || envelope.CausationID != previousID {
			t.Errorf("published %d IDs = %+v, want causation previous and correlation kept", index, envelope)
		}
	}
}

func TestSendHonorsCancelledContextAndInvalidHeaders(t *testing.T) {
	t.Parallel()

	transport := &captureTransport{}
	sender, err := NewSender(transport, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	command := Command[user, commandResult]("users.create", 1).OnQueue("commands")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := sender.Send(ctx, command, user{Name: "Alice"}, SendOptions{}); !errors.Is(err, context.Canceled) {
		t.Errorf("Send with cancelled context = %v, want context.Canceled", err)
	}
	if len(transport.published) != 0 {
		t.Errorf("Send published with a cancelled context")
	}
	if _, err := sender.Send(t.Context(), command, user{Name: "ALICE-MARKER"}, SendOptions{Headers: map[string]string{"": "ALICE-MARKER"}}); err == nil || strings.Contains(err.Error(), "ALICE-MARKER") {
		t.Errorf("Send with an empty header key = %v, want a safe error", err)
	}
	transport.publishErr = errors.New("transport refused")
	if _, err := sender.Send(t.Context(), command, user{Name: "Alice"}, SendOptions{}); !errors.Is(err, transport.publishErr) {
		t.Errorf("Send transport error = %v, want it reachable", err)
	}
}
