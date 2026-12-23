# Glossary

## Consumer

A handler or subscriber of a message or event that a worker is configured to
read from a queue. In the graph it appears as a declared `consumes` edge from
the handler to the message or event; the worker and queue are named in the
evidence and there is no worker or queue node.

## Contract

A typed message identity: message type, result type, stable wire name, schema
version and optional queue. `Command`, `Query` and `Event` build contracts.

## Dead letter

A message moved aside after a fixed failure, with one fixed reason such as
`attempts`, `permanent`, `invalid_envelope` or `decode`. Dead letters never
store error text or payloads. The memory transport can list and replay chosen
ones by explicit message ID.

## Declared edge

A relationship exported in the message graph because a registration or worker
configuration wrote it down. Declared edges do not prove that a function calls,
publishes or handles the message, or that a worker runs.

## Drun task

A named step in `.drun/spec.drun`, run with `xdrun <task>`. The `ci` task is
the gate every change runs before it is committed.

## Envelope

The wire form of one message: ID, name and version, correlation and causation
IDs, creation time, attempt, content type, trace context, headers and payload.
It checks its fields before decoding and hides payload and header values in
formatting and logs.

## Outbox

The application's own messages table. Sending inside the application's
transaction with `Queue.In(tx)` saves the application's rows and the message
together on commit, or leaves both when the transaction rolls back. A separate
relay only makes sense for sending to another broker, and none exists yet.

## Processed key

A `(consumer, key)` row recorded by `sqlqueue.FirstTime` in the same
transaction as a handler's changes. `true` means this transaction inserted it;
`false` means another transaction has committed it, so the handler skips the
work. If the handler's transaction rolls back, the key is not recorded. It
protects changes in the same database only, not side effects outside it.

## SQL queue

The unreleased `github.com/concertalis/staffetta/sqlqueue` package: a durable
`Transport` and transactional outbox stored in the application's SQLite or
PostgreSQL database, imported without a driver or Persistence. The database
clock decides delays and leases; receivers poll at `PollInterval`; PostgreSQL
claims skip locked rows with `FOR UPDATE SKIP LOCKED`. It is not in a release
yet.

## Lease

A delivery's time-limited claim on a message. While a lease is valid no other
receiver gets that message. Each delivery gets a new lease token; an expired or
stale token returns `ErrLeaseLost`. The transport counts the attempt when it
gives out the message.

## Local publish

`Bus.Publish` calls subscribers in the caller's goroutine and stores nothing.
If the process stops, the event is lost; there is no delivery guarantee.

## Queue

A name on a contract that tells the sender and worker where a message goes. A
query cannot have one, and a contract without one cannot be sent. Queue names
follow the message-name grammar.

## Receipt

The transport's acceptance answer to a send. It carries only the envelope ID:
no result and no promise that a handler ran.

## Strict build

`uv run zensical build --clean --strict`. The strict flag turns a broken link or
a page missing from the navigation into a build failure instead of a published
mistake.

## Upcaster

A function that converts one message version to the next. A payload with an
older version goes through a complete converter chain before the handler; a
missing chain is an unknown version, never a guess.
