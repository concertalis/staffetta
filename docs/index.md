# Staffetta

Typed commands, queries and events with explicit contracts, bounded envelopes,
queues, an in-memory transport and a worker that can export its message graph.

> **Status: v0.1.0 released; `sqlqueue` unreleased.** Typed contracts, queues,
> sending, the memory transport, `Bus.Process`, version upcasters, the worker,
> descriptors and the transport conformance suite are in v0.1.0. On `master`
> after v0.1.0, the unreleased `sqlqueue` package adds a durable SQL queue, a
> transactional outbox and processed keys for SQLite and PostgreSQL. It is not
> in the v0.1.0 release yet. There is no broker adapter, relay or CLI program.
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
[ADR 0002](adr/0002-transport-and-worker.md). The proposed SQL queue and
outbox design is in [ADR 0003](adr/0003-sql-queue-and-outbox.md) and the
[SQL queue guide](sql-queue.md).

## Limits to know

- **A message can run more than once**, so handlers must be safe to repeat.
- **The memory transport loses everything when the process stops.** The
  unreleased `sqlqueue` package stores messages in the application's SQLite or
  PostgreSQL database.
- **`sqlqueue.FirstTime` records processed keys** in that same database, so a
  repeated delivery can skip a handler's changes. Side effects outside that
  database can still happen twice.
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
- **SQL queue and outbox (unreleased after v0.1.0).** `sqlqueue` provides a
  durable `Transport` and transactional outbox in the application's own SQLite
  or PostgreSQL database, plus `FirstTime` processed keys, `ForgetProcessed`,
  counts, dead letters and explicit dead-letter replay. `Queue.In(tx)` sends
  inside a `sql.Tx` or `persistence.Tx`; the database clock decides delays and
  leases; PostgreSQL claims use `FOR UPDATE SKIP LOCKED`. See
  [the SQL queue guide](sql-queue.md).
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
`memory/example_test.go`, `descriptor/example_test.go` and
`internal/sqltest/example_test.go` (test-only, needs a driver); `go test ./...`
runs them and `xdrun test` also runs the SQL test module.

## What it does not do

- No published release includes `sqlqueue`; no broker adapters, relay to
  another broker, `LISTEN/NOTIFY`, queue pause, ordering keys, CLI program or
  commands, or framework integration.
- No exactly-once delivery: processed keys protect only changes in the same
  database, and side effects outside it can repeat.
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
