# Staffetta

Typed commands, queries and events with explicit contracts, bounded envelopes,
queues, an in-memory transport and a worker that can export its message graph.

**Documentation:** <https://concertalis.github.io/staffetta/>

> **Status: v0.1.0 released; `sqlqueue` unreleased.** Typed contracts, queues,
> sending, the memory transport, `Bus.Process`, version upcasters, the worker,
> descriptors and the transport conformance suite are in v0.1.0. On `master`
> after v0.1.0, the unreleased `sqlqueue` package adds a durable SQL queue, a
> transactional outbox and processed keys for SQLite and PostgreSQL. It is not
> in the v0.1.0 release yet. There is no broker adapter, relay or CLI program.
>
> Until v1.0.0 a minor version may change the API. The
> [changelog](CHANGELOG.md) records every change.

## Install

```text
go get github.com/concertalis/staffetta@v0.1.0
```

Requires Go 1.27 or later. The root module and every published package import
only the standard library; the test-only module `internal/sqltest` has driver
dependencies.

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

## Limits to know

- **A message can run more than once**, so handlers must be safe to repeat.
- **The memory transport loses everything when the process stops.** The
  unreleased `sqlqueue` package stores messages in the application's SQLite or
  PostgreSQL database.
- **`sqlqueue.FirstTime` records processed keys** in that same database, so a
  repeated delivery can skip a handler's changes. Side effects outside that
  database can still happen twice.
- `Bus.Publish` is local and stores nothing: if the process stops, the event
  is lost.
- **Exactly-once delivery is never promised.**

## What works today

- **Contracts and queues.** `Command`, `Query` and `Event` bind message types,
  wire name and version. `OnQueue` gives a contract a queue; a query cannot
  have one. `Build` reports every problem at once and returns an immutable
  `Bus`.
- **Local bus.** `Bus.Dispatch` calls one handler in the caller's goroutine
  and returns its result. `Bus.Publish` calls subscribers in order and joins
  failures. Both stay local for queued contracts.
- **Sending and message identity.** `Sender.Send` and `SendEvent` encode and
  publish a queued contract through a `Publisher` (every `Transport` is one).
  `Receipt` carries only the envelope ID. `SendOptions` has headers, trace
  context and a delay. `MessageInfoFrom` returns the message identity; a send
  inside a handler keeps correlation and sets causation.
- **Envelopes and processing.** `Envelope` has bounded payloads and JSON depth
  with the JSON v2 codec. `Bus.Process` decodes an envelope and runs its
  handler or all subscribers, with distinct `ErrInvalidEnvelope`, `ErrDecode`,
  `ErrUnknownMessage` and `ErrNoHandler` failures. `Builder.Upcast` chains
  version converters.
- **Transport and memory adapter.** `Transport` covers publish, receive with
  a lease, extend, ack, retry, dead letter, capabilities and close.
  `memory.New` is for tests and development: bounded messages and payloads,
  copied messages, lease expiry, attempts, delayed delivery, dead letters,
  counts and explicit replay. It promises no order.
- **Conformance.** The importable `conformance` package runs the transport
  contract against any adapter, respects adapter capabilities and works with a
  synctest or real clock.
- **SQL queue and outbox (unreleased after v0.1.0).** `sqlqueue` provides a
  durable `Transport` and transactional outbox in the application's own SQLite
  or PostgreSQL database, plus `FirstTime` processed keys, `ForgetProcessed`,
  counts, dead letters and explicit dead-letter replay. `Queue.In(tx)` sends
  inside a `sql.Tx` or `persistence.Tx`; the database clock decides delays and
  leases; PostgreSQL claims use `FOR UPDATE SKIP LOCKED`. See
  [docs/sql-queue.md](docs/sql-queue.md).
- **Worker.** `worker.New` and `Worker.Run` share handler slots across queues,
  renew leases, retry with capped jittered backoff, dead-letter permanent and
  poison failures, isolate panics and `runtime.Goexit`, and drain on shutdown.
  `Permanent`, `Observation` and `Observe` let an application classify and
  record outcomes without payloads or headers.
- **Descriptors.** `descriptor.Export` emits a deterministic declared graph of
  messages, events, handlers, DTOs and symbols with `handles`, `accepts`,
  `returns`, `publishes` and `consumes` edges.

## Examples

Checked runnable examples live beside the packages they show: `example_test.go`
for dispatch, publish, sending, `Permanent`, `MessageInfoFrom` and
`Bus.Process`; `worker/example_test.go` for running a worker, a retry and a
dead-letter replay; `memory/example_test.go` for listing, counting and
replaying dead letters; `descriptor/example_test.go` for descriptor export;
and `internal/sqltest/example_test.go` for sending in a transaction and
`FirstTime` (that module is test-only and needs a driver). `go test ./...` runs
them; `xdrun test` also runs the SQL test module.

The public contract and the transport and worker decisions are in
[ADR 0001](docs/adr/0001-public-contract.md) and
[ADR 0002](docs/adr/0002-transport-and-worker.md). The proposed SQL queue and
outbox design is in [ADR 0003](docs/adr/0003-sql-queue-and-outbox.md) and
[docs/sql-queue.md](docs/sql-queue.md).

## What it does not do

- No published release includes `sqlqueue`; no broker adapters, relay to
  another broker, `LISTEN/NOTIFY`, queue pause, ordering keys, CLI program or
  commands, or framework integration.
- No exactly-once delivery: processed keys protect only changes in the same
  database, and side effects outside it can repeat.
- Descriptors record what a registration or worker configuration declared.
  They do not prove that a function publishes or handles a message, or that a
  worker runs.

## Place in the ecosystem

| | |
|---|---|
| Layer | data |
| Umbrella milestone | M5 |
| Ecosystem dependencies | none |
| Optional adapters | `contracts` |
| Used by | `workflow`, `scheduler`, `mailer` |

Releases independently once its own gates pass. Never promise exactly-once delivery.

Every Concertalis component works without the framework distribution, an LLM,
MCP, a network connection or telemetry.

## License

BSD-3-Clause. See [LICENSE](LICENSE).

---

Part of the Concertalis ecosystem. A Phillarmonic Software project.
