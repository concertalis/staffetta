# Staffetta

Typed commands, queries and events with explicit contracts, bounded envelopes,
queues, an in-memory transport and a worker that can export its message graph.

> **Status: v0.1.0.** Typed contracts, queues, sending, the memory transport,
> `Bus.Process`, version upcasters, the worker, descriptors and the transport
> conformance suite work today. There is no durable transport, SQL transport,
> outbox, inbox, broker adapter or CLI program yet.
>
> Until v1.0.0 a minor version may change the API. The
> [changelog](https://github.com/concertalis/staffetta/blob/master/CHANGELOG.md)
> records every change.

Install the module with Go 1.27 or later:

```text
go get github.com/concertalis/staffetta@v0.1.0
```

The accepted public API is in [ADR 0001](adr/0001-public-contract.md); queues,
transports, the worker and consumer edges are in
[ADR 0002](adr/0002-transport-and-worker.md).

## Limits to know

- **A message can run more than once**, so handlers must be safe to repeat.
- **Nothing recognises duplicates yet** for a handler.
- **The memory transport loses everything when the process stops**, so v0.1.0
  has **no durable transport**.
- `Bus.Publish` is local and stores nothing.
- **Exactly-once delivery is never promised.**

## Quick start

Send a command to a queue, then run a worker that handles it and stops:

```go
import (
	"context"
	"fmt"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/memory"
	"github.com/concertalis/staffetta/worker"
)

type createUser struct{ Name string }
type userCreated struct{ Greeting string }

create := staffetta.Command[createUser, userCreated]("users.create", 1).OnQueue("users")
ctx, cancel := context.WithCancel(context.Background())
defer cancel()
builder := staffetta.NewBuilder()
builder.Register(create, func(_ context.Context, message createUser) (userCreated, error) {
	fmt.Println("handled", message.Name)
	cancel() // Stop after one message. A real worker runs until shutdown.
	return userCreated{Greeting: "Hello " + message.Name}, nil
})
bus, err := builder.Build()
if err != nil {
	return err
}

transport := memory.New(memory.Options{})
sender, err := staffetta.NewSender(transport, staffetta.DefaultEnvelopeOptions())
if err != nil {
	return err
}
w, err := worker.New("users", bus, transport, worker.Options{Queues: []string{"users"}})
if err != nil {
	return err
}
if _, err := sender.Send(ctx, create, createUser{Name: "Alice"}, staffetta.SendOptions{}); err != nil {
	return err
}
// Run lets the running handler finish before it returns.
return w.Run(ctx)
```

## What works today

- **Contracts and queues.** `Command`, `Query` and `Event` bind message types,
  wire name and version. `OnQueue` gives a contract a queue; a query cannot
  have one. `Build` reports every problem at once and returns an immutable
  `Bus`.
- **Local bus.** `Dispatch` calls one handler synchronously; `Publish` calls
  subscribers in order and joins failures. Both stay local for queued
  contracts.
- **Sending.** `Sender.Send` and `SendEvent` publish queued contracts.
  `Receipt` carries only the envelope ID. `SendOptions` has headers, trace
  context and a delay. `MessageInfoFrom` gives a handler the message identity;
  a nested send keeps correlation and sets causation.
- **Envelopes and processing.** `Envelope` bounds payloads and JSON depth, and
  `Bus.Process` decodes and runs its handler or subscribers with distinct
  `ErrInvalidEnvelope`, `ErrDecode`, `ErrUnknownMessage` and `ErrNoHandler`
  failures. `Builder.Upcast` chains version converters.
- **Transport and memory adapter.** `Transport` covers publish, receive with
  a lease, extend, ack, retry, dead letter, capabilities and close.
  `memory.New` is process-local: bounded messages and payloads, copied
  messages, leases, attempts, delayed delivery, dead letters, counts and
  explicit replay. It promises no order.
- **Conformance.** The importable `conformance` package runs the transport
  contract against any adapter, respects adapter capabilities and works with a
  synctest or real clock.
- **Worker.** `worker.New` and `Worker.Run` share handler slots across queues,
  renew leases, retry with capped jittered backoff, dead-letter permanent and
  poison failures, isolate panics and `runtime.Goexit`, and drain on shutdown.
  `Permanent` and `Observe` classify and report outcomes without payloads or
  headers.
- **Descriptors.** `descriptor.Export` takes messages and workers and emits a
  deterministic declared graph of `message`, `event`, `handler`, `DTO` and
  `symbol` nodes with `handles`, `accepts`, `returns`, `publishes` and
  `consumes` edges. Worker and queue names appear only in consume evidence.

Checked runnable examples live in `example_test.go`, `worker/example_test.go`,
`memory/example_test.go` and `descriptor/example_test.go`; `go test ./...`
runs them.

## What it does not do

- No durable or SQL transport, outbox or inbox, broker adapters, queue pause,
  ordering keys, CLI program or commands, or framework integration.
- No duplicate recognition for a handler yet.
- Building descriptors runs no handler and no publisher. A declared edge does
  not prove that a function really publishes or handles the message, and a
  `consumes` edge does not prove that a worker runs.

## Development

Use Drun as the project entrypoint:

```bash
xdrun --list
xdrun ci
```

The CI task checks formatting, static analysis, linting, tests, build,
security, vulnerabilities, and this documentation site.
