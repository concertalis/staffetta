# ADR 0002: Queues, transports and the worker

- **Status:** Accepted on 2026-12-23
- **Date:** 2026-12-22
- **Deciders:** Phillarmonic Software
- **Scope:** the queue, transport, process, upcaster, worker and consumer descriptor additions to `github.com/concertalis/staffetta`
- **Builds on:** [ADR 0001](0001-public-contract.md)

## Context

ADR 0001 delivers synchronous dispatch, local publish, bounded envelopes and a
declared message graph. Sending a message to a queue needs a queue name on the
contract, a non-generic transport boundary, an in-memory adapter for tests
before persistence exists, a worker that honours the at-least-once limits, old
message version conversion, and a graph edge that says which handler consumes
a queue.

The message poisoning surface is the envelope, codec, transport, leases,
retries and dead letters. The design keeps payloads and headers out of
diagnostics, counts attempts in the transport, quarantines poison messages
after a bounded number of attempts, and never promises exactly once.

## Decision

### 1. Queue belongs to the contract

`OnQueue(queue)` returns a changed copy of a contract or event contract,
`Queue()` reads it back, and the queue is checked by `Build` with the same
wire-name grammar as a message name. A contract without a queue cannot be
sent: `Send` and `SendEvent` return an error that tells the caller to use
`OnQueue`. There is no default queue.

`Build` reports:

- a queue name that does not satisfy the wire-name grammar;
- the same message with two different queues, including one without a queue;
- a query with a queue, because its caller needs the result.

A query with a queue is refused by both `Build` and `Send`. `Dispatch` and
`Publish` remain local for a contract that has a queue and do not use the
transport.

`Receipt` carries only the envelope ID. It says the transport accepted the
message; it has no result and says nothing about a handler running.
`SendOptions` carries headers, trace context and a delay. A negative delay is
an error. When a send happens inside a handler running under a worker, the new
envelope takes the current message's ID as its causation ID and keeps the
current correlation ID. The worker puts that identity in the handler context,
and `MessageInfoFrom(ctx)` returns the ID, name, version, correlation ID,
causation ID and attempt. It never carries the payload or headers. When the
current message has no correlation ID, its own ID starts the correlation.

### 2. Transport interface

The transport interface is non-generic and lives in the root package:

```go
type Transport interface {
	Publish(ctx context.Context, queue string, e Envelope, delay time.Duration) error
	Receive(ctx context.Context, queue string, lease time.Duration) (Delivery, error)
	Extend(ctx context.Context, l Lease, d time.Duration) (time.Time, error)
	Ack(ctx context.Context, l Lease) error
	Retry(ctx context.Context, l Lease, delay time.Duration) error
	DeadLetter(ctx context.Context, l Lease, reason Reason) error
	Capabilities() Capabilities
	Close() error
}
```

`Receive` waits until a message is ready, the context ends or the transport
is closed, and gives one message with a lease. While the lease is valid no
other receiver gets that message. The transport counts the attempt when it
gives the message out, so the first delivery is attempt 1 and a worker crash
still uses up an attempt. When a lease ends without `Ack`, `Retry` or
`DeadLetter`, the message is delivered again. Each delivery gets a new lease
token; an old or expired token returns `ErrLeaseLost` and changes nothing, so a
late `Ack` cannot remove a message another worker now holds.

`Extend` replaces a live lease's expiry with the transport's current time plus the requested duration, and returns that expiry. The new expiry can be earlier than the old one. Waiting receivers must see the message become ready at the new expiry.

`Capabilities` has `Durable`, `LeaseExtension`, `DelayedDelivery` and
`MaxPayloadBytes`. The worker uses `LeaseExtension`, the sender uses
`DelayedDelivery` and `MaxPayloadBytes`, and the conformance suite uses the
capability fields to describe the adapter.

The fixed dead-letter reasons are `attempts`, `permanent`,
`invalid_envelope` and `decode`. `Reason` is a string type in the root
package. A dead letter never stores an error text.

`ErrLeaseLost`, `ErrQueueFull`, `ErrDuplicateMessage` and `ErrClosed` are root
sentinels tested with `errors.Is`.

Every call must return soon after its context ends, and a `Receive` that ends
this way must not keep a message. A worker with more queues than free handlers
may end a `Receive` after 50 ms, so an adapter must return a ready message
faster than that.

`Publish` never replaces a stored message. An adapter that recognises a
repeated ID returns `ErrDuplicateMessage` and leaves the first message as it
is. An adapter that cannot recognise it delivers both.

### 3. Memory transport

The adapter is package `memory` (`github.com/concertalis/staffetta/memory`).
Everything is lost when the process stops; this is the first statement in its
documentation. `memory.New(Options)` returns a transport with `MaxMessages`
defaulting to 10,000 and `MaxPayloadBytes` defaulting to 1 MiB. Waiting,
leased, delayed and dead messages all count toward `MaxMessages`. When it is
full, `Publish` returns `ErrQueueFull` immediately and never silently drops a
message. It returns `ErrDuplicateMessage` while the queue holds a message with
the same ID, dead letters included. After `Ack` the ID is forgotten.

`Publish` validates the envelope, refuses a payload over the limit, copies
the header, trace and payload maps on the way in and out, and validates a
non-negative delay. `Receive` makes a deep copy on the way out. No caller can
change a stored message. Leases and delays use timers that are stopped on
every path; the transport starts no background goroutine, so closing it leaves
nothing behind. `Close` wakes every receiver, is safe to call twice and makes
every later call return `ErrClosed`. It promises no order: retries and several
workers change it.

The concrete memory transport also exposes the operator surface that later
adapters may grow into:

- `DeadLetters(queue)` lists dead letters with ID, name, version, attempt,
  reason and dead-letter time, never payloads.
- `Counts(queue)` returns waiting, leased, delayed and dead message counts.
- `ReplayDeadLetters(queue, ids)` puts the named dead letters back with their
  IDs, starts their attempt count again at 0 and refuses an empty list. There
  is no "all" operation.

### 4. Conformance suite

`conformance` is an importable package that runs the same scenarios against
any `Transport`: redelivery after a lease ends, stale leases, attempt
counting, unchanged message contents, lengthened and shortened leases, repeated IDs, delay,
dead letters, cancellation, closing and concurrent receivers.
`conformance.Run(t, newTransport, timeControl)` takes the time control as a
parameter. The memory tests pass a synctest time control; a later adapter with
real clocks passes the real time control. Tests with deliberately broken
transports show that the suite fails them.

### 5. Processing an envelope on the bus

A decoded nil interface is passed to the handler or subscriber as nil. Upcasters can accept and return nil interfaces as well.

`Bus.Process(ctx, envelope, codec) error` decodes an envelope and runs its
handler or subscribers. `Register` and `Subscribe` store typed closures that
decode and call; calling handlers uses no reflection. A command's result is
discarded. An event is one message whatever the number of subscribers: if one
subscriber fails, the others still run, and a retry runs all subscribers
again, so subscribers must be safe to run more than once. The others also run
when one panics or calls `runtime.Goexit`; the panic then reaches the caller,
and the errors of the others are dropped.

Process failures are distinguishable with `errors.Is`:

- `ErrInvalidEnvelope` for an invalid envelope;
- `ErrDecode` for a payload or upcast conversion that does not decode;
- `ErrUnknownMessage` for an unknown message or an unknown version;
- `ErrNoHandler` for a known message with no handler, including an event with
  no subscriber.

An envelope is validated before any payload is decoded. Process errors never
quote the payload or the headers. The handler context carries `MessageInfo`
built from the envelope, so a send inside a handler keeps correlation and sets
causation.

### 6. Old message versions

`func (b *Builder) Upcast[From, To any](name string, fromVersion int, fn func(From) (To, error))`
converts version N to N+1. With several converters a payload goes through the
chain and then to the handler. `Origin` has no effect on an upcaster and
upcasters do not appear in the descriptor graph, so the method returns
nothing; the sketch's `*Registration` return would be an option with no
effect.

`Build` checks that the message exists, converter versions are positive, have
no duplicate step and no gap up to the registered version, the Go types of
neighbouring converters match, the last type is the registered message type
and no converter targets a version newer than the registered one. A nil
function is refused. A version without a complete chain, or newer than the
registered one, is an unknown version and is never guessed. A converter's
error is classified as a decode failure and its text is not copied into the
diagnostic.

### 7. Worker

The package is `worker`: `worker.New(name, bus, transport, options) (*Worker, error)`
and `Worker.Run(ctx) error`. `New` refuses an empty queue list, a queue with
no handler on the bus, a missing or invalid name, a duplicate queue, a nil bus
or transport, and limits that make no sense. The name follows the message-name
grammar. Defaults:

| Option | Default |
|---|---|
| `Queues` | required |
| `Concurrency` | 1 |
| `MessageTimeout` | 30 s |
| `Lease` | 30 s, renewed at a third of it while the handler runs |
| `MaxAttempts` | 5 |
| `RetryBase` / `RetryMax` | 1 s / 1 min |
| `ShutdownTimeout` | 30 s |
| `Codec` | JSON with default limits |
| `Observe` | none |

The retry wait starts at `RetryBase`, doubles up to `RetryMax` and adds a
random part of up to a quarter of the capped wait; the calculation never
overflows at a high attempt number.

| Outcome | Action |
|---|---|
| Handler succeeds | `Ack`, and only then |
| Handler fails, times out or panics | `Retry`, or `DeadLetter` after the last attempt |
| Handler returns `Permanent(err)` | `DeadLetter` now with `permanent` |
| Envelope invalid, payload or upcast does not decode | `DeadLetter` now with `invalid_envelope` or `decode` |
| Unknown message or version, or no handler | `Retry` as usual |
| Attempt above the limit on arrival | `DeadLetter` without running the handler |

`Permanent(err)` marks a handler failure that must not be retried and
`IsPermanent(err)` reports it. An event is permanent only when every failed
subscriber's error is, because a retry can still help the others. A panic is a failure of that message, not of
the process. The error says the handler panicked without including the panic
value for any `fmt` verb; the value is available through `errors.As` as
`*PanicError`. A handler
that calls `runtime.Goexit` also counts as a failure and frees its slot.

A message is taken only when a handler slot is free; messages are not
collected in advance. Queues with messages take turns. An empty queue gives its
slot up after 50 ms when another queue wants it, and then stands back for
250 ms for each queue of the worker. With 4 queues, a message on a quiet queue
can therefore wait about a second while the others keep every handler busy. A
handler that stays free for 10 ms ends that wait.

The worker also counts the lease time itself. When a lease is lost, or ends
because renewals keep failing, the handler context is cancelled and no `Ack`
is sent. On a timeout the handler context is
cancelled and the worker waits for the handler to return; the slot stays
taken, the lease is no longer renewed, and the message can then run again
while the first handler is still running. Applications must handle that
duplicate.

When `Run`'s context is cancelled, the worker stops receiving and lets running handlers finish. If an in-flight `Receive` returns a job that was already claimed, the worker still runs it in the same shutdown grace period. Giving it back would spend an attempt without running the handler. Handler contexts are still live during the grace period, and `Ack` still works.

After `ShutdownTimeout` the worker cancels handlers and waits up to one second for them to return. A handler that still succeeds is acknowledged; any other message is given back for delivery at once. Each transport call then has one second, so a forced stop adds at most three seconds. `Run` returns nil when every handler has returned. If a handler ignores its context, `Run` returns an error saying how many are still running. A second `Run` is an error. A failed transport call waits with the same growing backoff before retrying. If the transport closes before the work is done, `Run` returns `ErrClosed`.

`Observe` is optional and receives `Observation` values with message ID,
name, version, queue, attempt, duration, outcome, dead-letter reason and
error. It never receives payloads or headers. A handler's own error text can
contain anything, so the application decides whether to log it; the worker
writes no log itself. A panic in `Observe` does not stop the worker.
`Run` has the `func(context.Context) error` shape so it can be a serve hook
without importing any other module.

### 8. Descriptors

`MessageDescriptor` gains `Queue string`. `WorkerDescriptor` lives in the
root package with a `Name` and `Queues`. `worker.Descriptor()` returns it.
`descriptor.Export` accepts zero or more workers after the messages:

```go
func Export(messages []staffetta.MessageDescriptor, workers ...staffetta.WorkerDescriptor) (Graph, error)
```

Existing calls still compile and, for the same messages, give the same bytes.
For each worker and each message on one of its queues, Export adds a
`declared` `consumes` edge from every handler of that message to the message
or event node, with evidence
`worker <name> reads queue <queue> for <message> v<version>`.
The `handles` edge stays. Two workers on one queue produce one edge; workers
and queues are ordered so the retained evidence is stable. There is no worker
or queue node. Without a worker there are no `consumes` edges, even for a
message with a queue.

### 9. API additions

```go
package staffetta

func (c Contract[M, R]) OnQueue(queue string) Contract[M, R]
func (c Contract[M, R]) Queue() string
func (c EventContract[M]) OnQueue(queue string) EventContract[M]
func (c EventContract[M]) Queue() string

type Receipt struct{ ID uuid.UUID }
type SendOptions struct {
	Headers      map[string]string
	TraceContext map[string]string
	Delay        time.Duration
}
func NewSender(t Transport, options EnvelopeOptions) (*Sender, error)
func (s *Sender) Send[M, R any](ctx context.Context, c Contract[M, R], message M, options SendOptions) (Receipt, error)
func (s *Sender) SendEvent[M any](ctx context.Context, c EventContract[M], message M, options SendOptions) (Receipt, error)

type MessageInfo struct {
	ID            uuid.UUID
	CorrelationID uuid.UUID
	CausationID   uuid.UUID
	Name          string
	Version       int
	Attempt       int
}
func MessageInfoFrom(ctx context.Context) (MessageInfo, bool)

func Permanent(err error) error
func IsPermanent(err error) bool

func (b *Bus) Process(ctx context.Context, envelope Envelope, codec Codec) error
func (b *Builder) Upcast[From, To any](name string, fromVersion int, fn func(From) (To, error))

type WorkerDescriptor struct {
	Name   string
	Queues []string
}
```

## Non-goals

This ADR adds no SQL transport, outbox or inbox, no broker adapter, no CLI
commands, no queue pause, no ordering key and no integration with another
component. The memory transport is process-local and loses everything when the
process stops. Nothing recognises duplicate messages for a handler yet; that
arrives with SQL and idempotency support. A message can run more than once, so
handlers must be safe to repeat. Exactly-once delivery is not promised.

## Consequences

- Queues are shared contract values, so the sender and worker cannot disagree
  about where a message goes, and the graph can show the queue in consumer
  evidence.
- The transport boundary is testable without SQL, and the conformance suite
  keeps later adapters honest.
- Envelope processing, upcasting and the worker share one classification of
  failures, so a poison message becomes a dead letter instead of retrying
  forever.
- The graph now carries `consumes` edges, so impact analysis and message
  topology can reach consuming handlers.

## Amendment 1 (Accepted, 2026-12-23): handler errors are not decode failures

Amends sections 5 and 7.

The `decode` and `invalid_envelope` dead-letter reasons apply only when the
failure happened before any handler or subscriber ran. A real envelope
validation failure, payload decode failure, or upcast converter failure is
still classified before the handler and uses the same reason as before.

An error returned by a handler or subscriber is an ordinary handler failure,
even when it is or wraps `ErrDecode` or `ErrInvalidEnvelope` (for example a
handler that calls `Bus.Process` on another envelope and returns that error).
It is retried and then dead-lettered with `attempts`. `Permanent(err)` from a
handler still dead-letters at once with `permanent`, whatever it wraps.
`errors.Is` and `errors.As` still reach the handler's error through `Process`
and through `Observation.Err`, and its text is unchanged.

The phase is carried internally between the root package and the worker, with
no new exported name in the root package.

## Amendment 2 (Accepted, 2026-12-23): capabilities and conformance timing

Amends sections 2 and 4.

`DelayedDelivery` covers only a positive delay passed to `Publish`. When an
adapter reports it as false, `Publish` with a delay above zero must return an
error, and the conformance suite checks that error instead of delayed
delivery. `Retry` must support a positive delay in every adapter, because the
worker needs it to wait between attempts.

The conformance suite respects `LeaseExtension` and `DelayedDelivery`: when
`LeaseExtension` is false the stale-lease and closing scenarios do not call
`Extend`, while their other checks still run. The suite adds scenarios for two
separate queues, a valid JSON string payload at and one byte over
`MaxPayloadBytes` when it is above zero (skipped when the limit is too small
for a JSON string), and a `Receive` cancelled at about the moment a message
arrives. The cancellation scenario first cancels just before the publish, then
publishes and cancels 0 ms to 48 ms later, in steps of 2 ms.
The cancelled `Receive` either returns the delivery or leaves the message
available; it is never lost. The first `Receive` takes a long lease and the
second waits only half of it, so a lost message cannot become visible again by
lease expiry. A transport that takes a message and drops it on a cancel fails
reliably when it needs about 5 ms or more between the two; a window of 1 ms or
less is caught only by luck.

Each factory call must return an open transport that shares no stored messages
with another, for example by using its own schema or table prefix, and the
factory can be called from several goroutines at the same time because
scenarios run in parallel. `Run` returns when all scenarios have finished.
`TimeControl` keeps its `Run` and `Wait` methods.

The scenario timings tolerate an adapter whose calls take 40 ms, so a correct
adapter passes with a real clock as well as with `testing/synctest`.
Deliberately broken transports are checked with both clocks.

## Amendment 3 (Accepted, 2026-12-24): Sender takes a Publisher

Amends section 9. [ADR 0003](0003-sql-queue-and-outbox.md) decides that
`NewSender` takes a `Publisher` rather than a `Transport`:

```go
type Publisher interface {
	Publish(ctx context.Context, queue string, e Envelope, delay time.Duration) error
	Capabilities() Capabilities
}

func NewSender(p Publisher, options EnvelopeOptions) (*Sender, error)
```

Every `Transport` is a `Publisher`, so existing calls compile unchanged. It
lets a sender send through a SQL queue inside an application transaction.
