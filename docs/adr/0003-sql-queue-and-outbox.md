# ADR 0003: A SQL queue and outbox

- **Status:** Accepted on 2026-12-24
- **Date:** 2026-12-23
- **Deciders:** Phillarmonic Software
- **Scope:** the `sqlqueue` package in `github.com/concertalis/staffetta/sqlqueue`, the `Publisher`
  interface in the root package, and the test-only module `internal/sqltest`
- **Builds on:** [ADR 0002](0002-transport-and-worker.md)

## Context

Staffetta v0.1.0 ships the memory transport, which loses everything when the
process stops, and nothing recognises a repeated message for a handler. An
application that needs a message to survive a restart, or to be saved together
with its own rows, needs a durable transport and a record of keys a handler has
already processed.

The queue lives in the application's own SQLite or PostgreSQL database. There
is no separate broker and no relay. Sending inside the application's
transaction makes "both are saved, or neither is" the database's own commit
rule. The same table is what the worker reads. A separate relay would only
matter for sending to another broker, and none exists yet.

## Decision

### 1. The queue table is the outbox

The queue is a pair of tables in the application's database. Sending inside the
application's transaction and committing saves the application's rows and the
message together; rolling back leaves neither. The worker reads the same
messages table. There is no second copy and no relay process.

### 2. One package, `sqlqueue`, in the root module

The package is `github.com/concertalis/staffetta/sqlqueue`. It imports only the
standard library (`database/sql`, `context`, `time`, `uuid` and so on), never a
driver and never `persistence`. The application opens and owns its `*sql.DB`
and passes it to `sqlqueue.New`. The plan named `transports/sql`; this decision
replaces it with a package in the root module so applications do not have to
add a module dependency for the queue API.

The package declares its own `Querier` with `ExecContext`, `QueryContext` and
`QueryRowContext`, the same shape as `persistence.Querier`. `*sql.DB`,
`*sql.Conn`, `*sql.Tx` and `*persistence.Tx` satisfy it without `sqlqueue`
importing Persistence.

### 3. Tests that need a driver live in `internal/sqltest`

Driver and real-database tests live in `internal/sqltest`, a separate Go module
under the root module. It is for tests and their helpers only: the `internal`
path makes it unimportable from outside the repository and it gets no tag. It
requires `persistence` and its `sqlite` and `postgres` adapters at v0.1.0 to
prove the two libraries work together, and uses `replace` to reach the local
`staffetta` module while this work is local.

The root package tests cover everything that needs no driver, such as option
validation, table prefix grammar, dialect values and schema statements.

### 4. The database's clock decides

The database sets when a message is ready and when a lease ends. PostgreSQL
uses `clock_timestamp()`, not `now()`, because `now()` stands still inside a
transaction. SQLite uses `unixepoch('subsec')` scaled to microseconds. Times
are stored as whole number of microseconds since the Unix epoch. No
application clock participates in leases or delays, so several machines and a
wrong application clock agree.

### 5. Delivery stays "at least once"

A message can be delivered, or a handler can run, more than once. The
processed-key table protects changes in the same database only. An email, an
HTTP call or any other side effect outside that database can still happen
twice. Exactly-once delivery is never promised.

### 6. Receivers ask the database again

There is no push from the database in this version. `Receive` checks for a
ready message, then waits `Options.PollInterval` (default 20 ms) before asking
again, ending the wait early on context cancellation or `Close`. Because the
interval is bounded, a ready message is normally returned in less than 50 ms.
While another SQLite transaction is writing, the write lock is not available and
that limit cannot be met; applications should keep their write transactions
short.

### 7. Public API

In the root package:

```go
// Publisher is the part of a Transport that a Sender needs.
type Publisher interface {
	Publish(ctx context.Context, queue string, e Envelope, delay time.Duration) error
	Capabilities() Capabilities
}

func NewSender(p Publisher, options EnvelopeOptions) (*Sender, error) // was: Transport
```

Every `Transport` is a `Publisher`, so existing calls compile unchanged. The
changelog records the parameter type change.

In `sqlqueue`:

```go
package sqlqueue

type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type Dialect int

const (
	SQLite Dialect = iota + 1
	PostgreSQL
)

type Options struct {
	TablePrefix     string        // default "staffetta_"
	MaxPayloadBytes int           // default 1 MiB
	PollInterval    time.Duration // default 20 ms
}

type Counts struct {
	Waiting int
	Leased  int
	Delayed int
	Dead    int
}

type DeadLetter struct {
	Time    time.Time
	Name    string
	Reason  staffetta.Reason
	Version int
	Attempt int
	ID      uuid.UUID
}

func New(db *sql.DB, dialect Dialect, options Options) (*Queue, error)

type Queue struct{ /* unexported fields */ }

// Transport:
func (q *Queue) Publish(ctx context.Context, queue string, e staffetta.Envelope, delay time.Duration) error
func (q *Queue) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error)
func (q *Queue) Extend(ctx context.Context, l staffetta.Lease, d time.Duration) (time.Time, error)
func (q *Queue) Ack(ctx context.Context, l staffetta.Lease) error
func (q *Queue) Retry(ctx context.Context, l staffetta.Lease, delay time.Duration) error
func (q *Queue) DeadLetter(ctx context.Context, l staffetta.Lease, reason staffetta.Reason) error
func (q *Queue) Capabilities() staffetta.Capabilities
func (q *Queue) Close() error

// Transactional outbox and processed keys:
func (q *Queue) In(tx Querier) staffetta.Publisher
func (q *Queue) FirstTime(ctx context.Context, tx Querier, consumer, key string) (bool, error)
func (q *Queue) ForgetProcessed(ctx context.Context, before time.Time) (int64, error)

// Schema:
func (q *Queue) Schema() []string
func (q *Queue) CreateSchema(ctx context.Context) error

// Operator calls:
func (q *Queue) Counts(ctx context.Context, queue string) (Counts, error)
func (q *Queue) DeadLetters(ctx context.Context, queue string, limit int) ([]DeadLetter, error)
func (q *Queue) ReplayDeadLetters(ctx context.Context, queue string, ids []uuid.UUID) error
```

`New` refuses a nil database, an unknown or zero `Dialect`, a negative
`MaxPayloadBytes` or `PollInterval`, and a `TablePrefix` that breaks the
grammar below. `MaxPayloadBytes` defaults to 1 MiB (one byte over the limit is
refused) and `PollInterval` defaults to 20 ms. `Close` stops the queue, not
the database; after it every database operation and `In(tx).Publish` returns
`staffetta.ErrClosed`, while `Schema` and `Capabilities` still answer.

`Schema` returns the DDL statements for the application's own migrations, in
order. `CreateSchema` runs the same statements and is safe to run many times
and from several processes at once. It returns an error for an unknown dialect
or an invalid prefix. SQLite relies on `IF NOT EXISTS` and its write lock;
PostgreSQL takes a transaction advisory lock before creating the tables.

`DeadLetters` requires a positive `limit` and returns at most that many dead
letters, earliest dead-letter time first then ID. `ReplayDeadLetters` refuses an
empty list or a duplicate ID, and changes nothing when any named ID is not a
dead letter on that queue. `Counts` reports waiting, leased, delayed and dead
messages from the database clock.

### 8. Table layout

Two tables per prefix, `TablePrefix + "messages"` and `TablePrefix +
"processed"`, plus indexes for the claim and lease lookups. Names are:

| Object | Name |
|---|---|
| Messages | `<prefix>messages` |
| Messages primary key | `(queue, id)` |
| Claim index | `<prefix>messages_claim` on `(queue, visible_at_us)` where `dead_at_us = 0` |
| Lease index | `<prefix>messages_lease` on `(lease_token)` |
| Processed keys | `<prefix>processed` |
| Processed primary key | `(consumer, key)` |
| Processed time index | `<prefix>processed_time` on `(processed_at_us)` |

`TablePrefix` goes into SQL text. It is refused unless it matches
`^[a-z][a-z0-9_]*$` and is at most 48 bytes, which keeps every table, index
and generated primary-key name inside PostgreSQL's 63-byte identifier limit.
Everything else is a query parameter. The default is `"staffetta_"`; an empty
prefix in `Options` means the default.

Messages have these columns:

| Column | SQLite | PostgreSQL | Meaning |
|---|---|---|---|
| `queue` | `TEXT` | `TEXT` | Queue name |
| `id` | `TEXT` | `TEXT` | Envelope ID, UUID text |
| `name` | `TEXT` | `TEXT` | Message name |
| `version` | `INTEGER` | `BIGINT` | Message version |
| `correlation_id` | `TEXT` | `TEXT` | Correlation UUID text |
| `causation_id` | `TEXT` | `TEXT` | Causation UUID text |
| `content_type` | `TEXT` | `TEXT` | Content type |
| `created_at_us` | `INTEGER` | `BIGINT` | Envelope creation time |
| `attempt` | `INTEGER` | `BIGINT` | Deliveries counted so far |
| `visible_at_us` | `INTEGER` | `BIGINT` | When it is claimable next; for a lease, when it ends |
| `lease_token` | `TEXT` | `TEXT` | Current lease token, empty if none |
| `dead_reason` | `TEXT` | `TEXT` | Fixed dead-letter reason, empty if not dead |
| `dead_at_us` | `INTEGER` | `BIGINT` | When it was dead-lettered, 0 if not dead |
| `headers` | `BLOB` | `BYTEA` | JSON object, `null` when absent |
| `trace_context` | `BLOB` | `BYTEA` | JSON object, `null` when absent |
| `payload` | `BLOB` | `BYTEA` | Payload bytes, unchanged |

One "visible at" time covers new, delayed, retried and leased messages: a
leased message becomes visible again when its lease ends, and its old token no
longer matches. Dead letters are excluded by `dead_at_us = 0`. Processed keys
store `consumer`, `key` and `processed_at_us` (`INTEGER`/`BIGINT`).

The claim looks up `(queue, dead_at_us, visible_at_us)` through the partial
claim index. Lease calls (`Ack`, `Extend`, `Retry`, `DeadLetter`) look up
`lease_token` through the lease index. `ForgetProcessed` looks up
`processed_at_us` through the processed time index.

### 9. Rules for sending

- Validate the context, options, queue name, envelope, payload size and delay
  before any SQL, so a refused message never breaks a PostgreSQL transaction.
- PostgreSQL cannot store a zero byte or invalid UTF-8 as text, and the failed
  statement would end the application's transaction. The queue name, content
  type, consumer and key are refused for either, and headers and trace context
  for invalid UTF-8, on both databases.
- A repeated ID returns `staffetta.ErrDuplicateMessage`. The insert uses
  `ON CONFLICT (queue, id) DO NOTHING`; in PostgreSQL the transaction remains
  usable afterwards.
- `Queue.In(tx)` returns a `Publisher` that sends inside the given `Querier`.
  A message sent inside a transaction has no effect until the commit, so a
  `Receipt` from inside a transaction does not mean the message is stored yet.
- `In(nil)`, and sending through a finished transaction, return an error and
  never panic. After `Close`, sending through `In(tx)` returns
  `staffetta.ErrClosed`.
- On SQLite, a statement that is interrupted can end the whole transaction by
  itself. `persistence` notices that and returns its lost-transaction error; a
  plain `*sql.Tx` does not. Applications on SQLite should prefer Persistence's
  transaction runner.

### 10. Rules for receiving

- Never lose a message on cancel. Wait for a connection with the caller's
  context. After the transaction has begun, run the claim and its commit with
  a context that ignores the caller's cancellation and has its own short limit
  (5 seconds). If the claim succeeded, return the message even when the caller
  has just cancelled. If the claim was not made, the message stays available
  and the caller receives its context error.
- SQLite looks for a ready message with a read first, so an idle worker never
  takes the write lock. It then acquires a connection with the caller's context
  and starts the claim transaction with `BEGIN IMMEDIATE` using the caller's
  context, and only after that protects the claim and the commit. It never
  returns a connection to the pool with an open transaction: if a rollback
  fails, it discards the connection with `driver.ErrBadConn`.
- PostgreSQL claims with `SELECT ... FOR UPDATE SKIP LOCKED` inside a
  transaction on a dedicated connection, then updates the row and commits under
  the protected context. Receivers do not wait for each other.
- The attempt is counted by the claim. Every delivery gets a new random lease
  token. A call with an old or expired token changes nothing and returns
  `staffetta.ErrLeaseLost`.
- A ready message is normally returned in less than 50 ms. While another
  SQLite transaction is writing, that is not possible because SQLite has one
  writer. Applications should keep write transactions short.
- PostgreSQL claims name their isolation level, `READ COMMITTED`, because
  `SKIP LOCKED` returns conflict errors when the database defaults to a stricter
  one. `Publish` outside a transaction and the lease calls are single
  statements; after a serialization failure (`40001`), which changes nothing,
  they run once more at `READ COMMITTED`.
- A stored row that cannot be read back (damaged UUIDs, headers, trace
  context or envelope fields, or a value of the wrong type, which SQLite
  accepts in any column) is dead-lettered with `invalid_envelope` and its
  attempt is not counted. Each damaged row is committed in its own claim
  transaction, so it leaves the queue even when no valid message follows, and
  `Receive` looks again at once. It never blocks the queue or retries forever.
- `DeadLetters` omits a damaged dead letter whose stored ID is not a UUID or
  whose reason is not one of the fixed reasons, because it cannot be named as
  a `DeadLetter`. Omitted rows do not use up the limit, and `Counts` still
  counts them as dead. Another value that cannot be read is listed as zero or
  empty.
- `Close` wakes waiting receivers, is safe to call twice, and starts no
  background work.

### 11. Rules for processed messages

- A handler calls `FirstTime` inside the same transaction as its own changes.
  If that transaction rolls back, the key is not recorded and the next
  delivery runs again.
- `FirstTime` refuses a `*sql.DB`. The key would stay when the handler fails, so
  the retry would skip work that never happened.
- `FirstTime` inserts `(consumer, key)` with `ON CONFLICT DO NOTHING` using the
  database clock. `true` means this transaction inserted the key. `false`
  means another transaction has committed the key. While another transaction
  is still open, the call waits (SQLite bounded by the busy timeout) or returns
  a conflict error.
- With `Serializable` on PostgreSQL the loser can get SQLSTATE `40001`.
  Returning the error is enough: the worker retries, and the next attempt gets
  `false` once the winner has committed.
- `consumer` separates two handlers that receive the same event. An empty
  consumer or key is refused.
- `ForgetProcessed(ctx, before)` deletes keys recorded before the given
  application time and returns how many were deleted. It is never called
  automatically. If a key is deleted while its message can still be retried or
  replayed, the message runs again.

### 12. Privacy

No error, log or `String` output may contain a payload, a header value or a
connection string. Driver errors can quote values, so driver errors are wrapped
with fixed context and never with SQL arguments or envelope contents. `Counts`
and `DeadLetters` never return payloads or headers. Tests include a marker text
in payloads and headers and check that it appears in no error or rendering.

### 13. Behaviour table

| Behaviour | SQLite | PostgreSQL |
|---|---|---|
| Send inside a transaction, then roll back | Nothing is delivered | The same |
| Send inside a transaction that is still open | Not visible to receivers | The same |
| Same ID twice with `ON CONFLICT DO NOTHING` | 0 rows; the transaction still commits and `ErrDuplicateMessage` is returned | The same; the transaction remains usable |
| `Receive` cancelled during the claim, using the caller's context | Nothing lost in 400 tries | The message can be lost until its lease ends (306 of 400 tries in the prototype) |
| The same, with the claim protected from cancellation | Nothing lost | Nothing lost |
| Protected claim while another transaction is writing | `Receive` waits for the write lock until the context ends, also past the busy timeout | Returns at once, receivers do not wait for each other |
| `BEGIN IMMEDIATE` with a 50 ms context while another transaction writes | Stops after about 51 ms | Does not apply |
| 8 handlers record the same key at once, default isolation | 1 runs, 7 skip | The same |
| The same with `Serializable` | 1 runs, 7 skip | 1 runs, 7 get a conflict error (`40001`) |
| 8 processes run `CREATE TABLE IF NOT EXISTS` at once | Works | Without a lock, 54 of 80 failed with `23505`; `CreateSchema` holds a transaction advisory lock and passes |
| The pool has one connection and a transaction holds it | `Receive` stops on time when waiting for the connection with the caller's context | The same |
| A damaged stored row | Dead-lettered as `invalid_envelope`, also when it is the only message; the next ready message is delivered | The same |
| 8 receivers, 400 messages, the database defaults to `REPEATABLE READ` or `SERIALIZABLE` | Does not apply | No errors; a claim that kept the default had 123 and 2,545 conflict errors |
| Two transactions send or receive with the database clock and a wrong application clock | Leases and delays follow the database | The same |
| 2,000 messages, 8 receivers | No duplicates, no errors, about 0.5 s in the prototype | The same |

## Non-goals

This ADR adds no relay to another broker, no `LISTEN/NOTIFY`, no ordering
keys, no queue pause, no other database, no CLI tool and nothing on GitHub. It
does not change how the worker processes a delivery or how the memory
transport stores messages. It adds no `require` or `replace` to the root
`go.mod`; only the test-only `internal/sqltest` module has dependencies.

## Consequences

- Applications get a durable transport, a transactional outbox and a
  processed-key table without a broker or a second system to run.
- `Sender` now depends on `Publisher` rather than the whole `Transport`, so it
  can send inside an application transaction.
- SQLite serialises writers, so a busy writer delays claims; PostgreSQL
  receivers skip locked rows and do not wait.
- SQLite does not serve waiting writers in order. The single-statement writes
  and claims of one `Queue` therefore take turns, so that none of them waits
  past the busy timeout because of the others. Other queues and the
  application can still make a write fail with `SQLITE_BUSY`.
- The PostgreSQL serializable case returns a conflict error rather than
  `false`; callers check the dialect or retry the transaction and then get
  `false`.
