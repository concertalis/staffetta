package probe_test

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/concertalis/staffetta/internal/probe"
)

type probeCommand struct {
	Name string
}

type probeResult struct {
	ID uuid.UUID
}

func probeHandler(context.Context, probeCommand) (probeResult, error) {
	return probeResult{}, nil
}

func probeSubscriber(context.Context, probeCommand) error {
	return nil
}

func probePublisher(context.Context, probeCommand) error {
	return nil
}

type probeTransport struct{}

func (probeTransport) Publish(context.Context, string, probe.Envelope, time.Duration) error {
	return nil
}

func (probeTransport) Receive(context.Context, string, time.Duration) (probe.Delivery, error) {
	return probe.Delivery{}, nil
}

func (probeTransport) Extend(context.Context, probe.Lease, time.Duration) (time.Time, error) {
	return time.Time{}, nil
}
func (probeTransport) Ack(context.Context, probe.Lease) error { return nil }
func (probeTransport) Retry(context.Context, probe.Lease, time.Duration) error {
	return nil
}

func (probeTransport) DeadLetter(context.Context, probe.Lease, probe.Reason) error {
	return nil
}
func (probeTransport) Capabilities() probe.Capabilities { return probe.Capabilities{} }
func (probeTransport) Close() error                     { return nil }

func TestProbeCompilesPublicAPI(t *testing.T) {
	t.Parallel()

	command := probe.Command[probeCommand, probeResult]("users.create", 1).OnQueue("commands")
	query := probe.Query[probeCommand, probeResult]("users.get", 1)
	event := probe.Event[probeCommand]("users.changed", 1).OnQueue("events")
	if command.Queue() != "commands" || event.Queue() != "events" || query.Queue() != "" {
		t.Fatal("OnQueue did not set the queue")
	}

	var _ probe.Definition = command
	var _ probe.Definition = query
	var _ probe.Definition = event
	if command.Kind() != probe.KindCommand || query.Kind() != probe.KindQuery || event.Kind() != probe.KindEvent {
		t.Fatal("contract kinds do not match their constructors")
	}
	if command.Name() != "users.create" || query.Name() != "users.get" || event.Name() != "users.changed" {
		t.Fatal("contract names do not match their constructors")
	}
	if command.Version() != 1 || query.Version() != 1 || event.Version() != 1 {
		t.Fatal("contract versions do not match their constructors")
	}
	if command.MessageType() == "" || command.ResultType() == "" || event.MessageType() == "" {
		t.Fatal("contract type names are empty")
	}

	limits := probe.DefaultLimits()
	if limits.MaxPayloadBytes <= 0 || limits.MaxDepth <= 0 {
		t.Fatal("default limits are not positive")
	}
	codec := probe.NewJSONCodec(limits)
	var _ probe.Codec = codec
	if codec.ContentType() == "" {
		t.Fatal("codec has no content type")
	}

	source := uuid.New
	clock := func() time.Time { return time.Unix(0, 0).UTC() }
	builder := probe.NewBuilder()
	registration := builder.Register(command, probeHandler).Origin("users/bus.go", 12).HandlerSymbol("example.com/users.Create")
	if registration == nil {
		t.Fatal("Register returned nil")
	}
	if builder.Subscribe(event, probeSubscriber).Origin("users/bus.go", 20) == nil {
		t.Fatal("Subscribe returned nil")
	}
	if builder.Declare(query).Origin("users/bus.go", 30) == nil {
		t.Fatal("Declare returned nil")
	}
	if builder.DeclarePublisher(event, probePublisher).HandlerSymbol("example.com/users.Publish").Origin("users/bus.go", 40) == nil {
		t.Fatal("DeclarePublisher returned nil")
	}
	builder.Upcast("users.create", 1, func(in probeCommand) (probeCommand, error) { return in, nil })
	_ = probe.WorkerDescriptor{Name: "mail", Queues: []string{"emails"}}
	bus, buildErr := builder.Build()
	if buildErr != nil {
		t.Fatalf("Build: %v", buildErr)
	}
	if _, dispatchErr := bus.Dispatch(context.Background(), command, probeCommand{Name: "Alice"}); dispatchErr != nil {
		t.Fatalf("Dispatch: %v", dispatchErr)
	}
	if processErr := bus.Process(context.Background(), probe.Envelope{}, nil); processErr != nil {
		t.Fatalf("Process: %v", processErr)
	}
	if publishErr := bus.Publish(context.Background(), event, probeCommand{Name: "Alice"}); publishErr != nil {
		t.Fatalf("Publish: %v", publishErr)
	}
	descriptors := bus.Descriptors()
	if len(descriptors) == 0 {
		t.Fatal("Descriptors returned nothing")
	}
	_ = probe.MessageDescriptor{
		Name:        "users.create",
		Version:     1,
		Kind:        probe.KindCommand,
		MessageType: command.MessageType(),
		ResultType:  command.ResultType(),
		Source:      probe.Source{File: "users/bus.go", Line: 12},
		Handlers:    []probe.HandlerDescriptor{{Symbol: "example.com/users.Create", Source: probe.Source{File: "users/bus.go", Line: 12}}},
		Publishers:  []probe.PublisherDescriptor{{Symbol: "example.com/users.Publish", Source: probe.Source{File: "users/bus.go", Line: 40}}},
		Queue:       "commands",
	}

	options := probe.DefaultEnvelopeOptions()
	options.Codec = codec
	options.Limits = limits
	options.NewID = source
	options.Now = clock
	envelope, envelopeErr := probe.NewEnvelope(command, probeCommand{Name: "Alice"}, options)
	if envelopeErr != nil {
		t.Fatalf("NewEnvelope: %v", envelopeErr)
	}
	if validateErr := envelope.Validate(); validateErr != nil {
		t.Fatalf("Validate: %v", validateErr)
	}
	if _, decodeErr := probe.Decode(envelope, command, codec); decodeErr != nil {
		t.Fatalf("Decode: %v", decodeErr)
	}
	eventEnvelope, eventErr := probe.NewEventEnvelope(event, probeCommand{Name: "Alice"}, options)
	if eventErr != nil {
		t.Fatalf("NewEventEnvelope: %v", eventErr)
	}
	if _, decodeEventErr := probe.DecodeEvent(eventEnvelope, event, codec); decodeEventErr != nil {
		t.Fatalf("DecodeEvent: %v", decodeEventErr)
	}

	_ = probe.Envelope{
		ID:            uuid.New(),
		Name:          "users.create",
		Version:       1,
		CorrelationID: uuid.New(),
		CausationID:   uuid.New(),
		CreatedAt:     time.Unix(0, 0).UTC(),
		Attempt:       1,
		ContentType:   codec.ContentType(),
		TraceContext:  map[string]string{"traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"},
		Headers:       map[string]string{"tenant": "acme"},
		Payload:       []byte("{}"),
	}
	marker := "probe-secret-marker"
	redacted := probe.Envelope{
		Headers: map[string]string{"secret": marker},
		Payload: []byte(marker),
	}
	if text := redacted.String(); text == "" {
		t.Fatal("String returned empty")
	} else if contains(text, marker) {
		t.Fatal("String leaked the marker")
	}
	if text := redacted.GoString(); contains(text, marker) {
		t.Fatal("GoString leaked the marker")
	}
	logValue := redacted.LogValue()
	if contains(logValue.String(), marker) {
		t.Fatal("LogValue leaked the marker")
	}
	if probe.ErrNoHandler == nil || probe.ErrLeaseLost == nil || probe.ErrQueueFull == nil || probe.ErrDuplicateMessage == nil || probe.ErrClosed == nil {
		t.Fatal("transport sentinels are nil")
	}
	if probe.ErrInvalidEnvelope == nil || probe.ErrDecode == nil || probe.ErrUnknownMessage == nil {
		t.Fatal("process sentinels are nil")
	}
	var _ probe.Transport = probeTransport{}
	caps := probe.Capabilities{Durable: false, LeaseExtension: true, DelayedDelivery: true, MaxPayloadBytes: 1024}
	_ = caps
	_ = []probe.Reason{probe.ReasonAttempts, probe.ReasonPermanent, probe.ReasonInvalidEnvelope, probe.ReasonDecode}
	_ = probe.Delivery{
		Envelope: probe.Envelope{},
		Lease:    probe.Lease{Token: "token"},
		Queue:    "commands",
	}
	sender, senderErr := probe.NewSender(probeTransport{}, options)
	if senderErr != nil {
		t.Fatalf("NewSender: %v", senderErr)
	}
	receipt, sendErr := sender.Send(context.Background(), command, probeCommand{Name: "Alice"}, probe.SendOptions{
		Headers:      map[string]string{"tenant": "acme"},
		TraceContext: map[string]string{"traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"},
		Delay:        time.Second,
	})
	if sendErr != nil {
		t.Fatalf("Send: %v", sendErr)
	}
	if _, sendEventErr := sender.SendEvent(context.Background(), event, probeCommand{Name: "Alice"}, probe.SendOptions{}); sendEventErr != nil {
		t.Fatalf("SendEvent: %v", sendEventErr)
	}
	_ = receipt.ID
	info, ok := probe.MessageInfoFrom(context.Background())
	if ok {
		_ = info.ID
	}
	_ = probe.MessageInfo{
		ID:            uuid.New(),
		Name:          "users.create",
		Version:       1,
		CorrelationID: uuid.New(),
		CausationID:   uuid.New(),
		Attempt:       1,
	}
	if probe.Permanent(nil) != nil {
		t.Fatal("Permanent(nil) is not nil")
	}
	if probe.IsPermanent(nil) {
		t.Fatal("IsPermanent(nil) is true")
	}
}

func TestProbeCompilesSQLQueueAPI(t *testing.T) {
	t.Parallel()

	var _ probe.Publisher = probeTransport{}
	var _ probe.Publisher = (*probe.SQLQueue)(nil)
	queue, err := probe.New(nil, probe.SQLite, probe.SQLQueueOptions{
		TablePrefix:     "staffetta_",
		MaxPayloadBytes: 1 << 20,
		PollInterval:    time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var _ probe.Transport = queue
	if _, postgresErr := probe.New(nil, probe.PostgreSQL, probe.SQLQueueOptions{}); postgresErr != nil {
		t.Fatalf("New PostgreSQL: %v", postgresErr)
	}
	var tx probe.SQLQueueQuerier
	_ = queue.In(tx)
	_, _ = queue.FirstTime(context.Background(), tx, "worker", "key")
	_, _ = queue.ForgetProcessed(context.Background(), time.Now())
	_ = queue.Schema()
	_ = queue.CreateSchema(context.Background())
	_, _ = queue.Counts(context.Background(), "commands")
	_, _ = queue.DeadLetters(context.Background(), "commands", 10)
	_ = queue.ReplayDeadLetters(context.Background(), "commands", []uuid.UUID{uuid.New()})
	_ = probe.SQLQueueCounts{Waiting: 1, Leased: 1, Delayed: 1, Dead: 1}
	_ = probe.SQLQueueDeadLetter{
		Time:    time.Now(),
		Name:    "users.create",
		Reason:  probe.ReasonAttempts,
		Version: 1,
		Attempt: 1,
		ID:      uuid.New(),
	}
}

func contains(text, marker string) bool {
	for i := 0; i+len(marker) <= len(text); i++ {
		if text[i:i+len(marker)] == marker {
			return true
		}
	}
	return false
}
