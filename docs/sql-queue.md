# SQL queue and outbox

> Available since v0.2.0. The design is [ADR 0003](adr/0003-sql-queue-and-outbox.md).

`github.com/concertalis/staffetta/sqlqueue` is a durable Staffetta transport and
transactional outbox stored in the application's own SQLite or PostgreSQL
database. It imports only the standard library and never a driver or
Persistence. The application passes its own `*sql.DB`.

Delivery stays **at least once**. A message can run more than once. The
processed-key table protects changes in the same database; an email, an HTTP
call or any other side effect outside that database can still happen twice.
Exactly-once delivery is never promised.

## Setup

`sqlqueue.New(db, dialect, options)` takes a `*sql.DB` the application owns and
one of `sqlqueue.SQLite` or `sqlqueue.PostgreSQL`. The zero dialect is refused.
Defaults:

| Option | Default |
|---|---|
| `TablePrefix` | `"staffetta_"` |
| `MaxPayloadBytes` | 1 MiB (`1 << 20`) |
| `PollInterval` | 20 ms |

`TablePrefix` goes into SQL text and is refused unless it matches
`^[a-z][a-z0-9_]*$` and is at most 48 bytes, which keeps every table, index and
primary-key name within PostgreSQL's 63-byte identifier limit. Everything else
is a parameter.

`CreateSchema(ctx)` creates the two tables and their indexes. It is safe to run
many times and from several processes at once: SQLite uses `IF NOT EXISTS` and
its write transaction, and PostgreSQL holds a transaction advisory lock.
Applications that run their own migrations can call `Schema()` and execute the
returned statements in order.

`Queue.Close()` stops the queue and wakes waiting receivers. It does not close
the application's database. Every later database operation and
`In(tx).Publish` returns `staffetta.ErrClosed`; `Schema` and `Capabilities`
still answer.

The tables are `<prefix>messages` with primary key `(queue, id)` and
`<prefix>processed` with primary key `(consumer, key)`, plus a partial claim
index on `(queue, visible_at_us)` where `dead_at_us = 0`, a lease index on
`lease_token` and a processed time index on `processed_at_us`. One
`visible_at_us` covers waiting, delayed, retried and leased messages; times are
whole microseconds from the database's clock. Payloads are stored as bytes
unchanged.

SQLite also has a partial index for rows with a non-integer `visible_at_us`. Run `CreateSchema` on an existing SQLite queue, or apply the new index statement from `Schema()` in your migration, to keep damage checks indexed. `Receive` quarantines these rows and rows with negative attempts as `invalid_envelope` without incrementing their attempts.

`Queue` implements `staffetta.Transport` and `staffetta.Publisher`, so it works
with `worker.New` and passes the transport conformance suite.

## Sending

`Publish(ctx, queue, envelope, delay)` validates the context, queue name,
envelope, payload size and delay before any SQL. A repeated ID on the same queue
returns `staffetta.ErrDuplicateMessage` and leaves the first message unchanged.

The queue name, content type, consumer and key must be UTF-8 without a zero
byte, and headers and trace context must be UTF-8. PostgreSQL cannot store the
rest as text, and its error would end your transaction, so the queue refuses
them first on both databases.

To save a message together with the application's own rows, send inside the
application's transaction with `queue.In(tx)`. `In` accepts any `Querier`:
`*sql.DB`, `*sql.Conn`, `*sql.Tx` and `*persistence.Tx`. A message sent inside a
transaction has no effect until the commit, so a `Receipt` returned inside a
transaction does not mean the message is stored yet. `In(nil)` and a finished
transaction return an error and never panic. After `Close`, sending through
`In(tx)` returns `staffetta.ErrClosed`.

The same code is the runnable `Example_sendInTransaction` in
`internal/sqltest/example_test.go` (that package is test-only and cannot be
imported):

```go
db, err := sqlite.OpenMemory()
if err != nil {
	panic(err)
}
defer func() { _ = db.Close() }()
queue, err := sqlqueue.New(db, sqlqueue.SQLite, sqlqueue.Options{})
if err != nil {
	panic(err)
}
defer func() { _ = queue.Close() }()
ctx := context.Background()
if schemaErr := queue.CreateSchema(ctx); schemaErr != nil {
	panic(schemaErr)
}
if _, execErr := db.ExecContext(ctx, "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"); execErr != nil {
	panic(execErr)
}
runner, err := persistence.NewRunner(db, sqlite.Dialect())
if err != nil {
	panic(err)
}

type createUser struct {
	Name string
}
create := staffetta.Command[createUser, struct{}]("users.create", 1).OnQueue("users")

err = runner.Run(ctx, sql.TxOptions{}, func(txCtx context.Context, tx *persistence.Tx) error {
	if _, execErr := tx.ExecContext(txCtx, "INSERT INTO users (id, name) VALUES (1, 'Alice')"); execErr != nil {
		return execErr
	}
	sender, senderErr := staffetta.NewSender(queue.In(tx), staffetta.DefaultEnvelopeOptions())
	if senderErr != nil {
		return senderErr
	}
	_, sendErr := sender.Send(txCtx, create, createUser{Name: "Alice"}, staffetta.SendOptions{})
	return sendErr
})
if err != nil {
	panic(err)
}
receiveCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
defer cancel()
delivery, err := queue.Receive(receiveCtx, "users", time.Second)
if err != nil {
	panic(err)
}
if err := queue.Ack(ctx, delivery.Lease); err != nil {
	panic(err)
}
fmt.Println("saved user and queued", delivery.Envelope.Name)
// Output:
// saved user and queued users.create
```

`NewSender` takes a `staffetta.Publisher` rather than a whole `Transport`, so
`queue.In(tx)` can be handed to it. Every `Transport` is a `Publisher`, so
existing calls compile unchanged.

On SQLite, a statement that is interrupted can end the whole transaction by
itself. Persistence's transaction runner notices that and refuses later
statements and the commit; a plain `*sql.Tx` does not. Applications on SQLite
should prefer `persistence.NewRunner`.

## Receiving and the worker

`Receive` waits for a ready message, claims it and gives it a lease. It looks
for a ready message with a read first (so an idle worker does not hold SQLite's
write lock) and asks again every `PollInterval`. There is no push from the
database in this version. A ready message is normally returned in less than
50 ms; while another SQLite transaction is writing, SQLite's single writer
blocks the claim and that limit cannot be met. Keep write transactions short.

The database clock decides when a message is ready and when a lease ends.
PostgreSQL uses `clock_timestamp()`, not `now()`, which stands still inside a
transaction. Changing the application's clock or the envelope's `CreatedAt`
does not change delays or leases.

A cancelled `Receive` never loses a message. It waits for a connection with the
caller's context, then runs the claim and its commit with a context that
ignores the caller's cancellation and has a 5-second limit. If the claim
succeeded, it returns the message even when the caller has just cancelled. If
no claim was made, the message stays available and the caller gets its context
error.

- **SQLite** starts the claim transaction with `BEGIN IMMEDIATE` using the
  caller's context, then protects the claim and the commit. If a rollback
  fails, the connection is discarded rather than returned to the pool with an
  open transaction.
- **PostgreSQL** uses `SELECT ... FOR UPDATE SKIP LOCKED`, so receivers do not
  wait for each other and skip a row another transaction has locked.

The attempt is counted by the claim and every delivery gets a new random lease
token. An old or expired token returns `staffetta.ErrLeaseLost` and changes
nothing.

A stored row that cannot be read back (damaged UUIDs, JSON headers, trace
context or envelope fields, or a value of the wrong type, which SQLite accepts
in any column) is dead-lettered with `invalid_envelope`, also when it is the
only message. Its attempt is not counted, and the receiver looks for the next
ready message at once. `DeadLetters` omits a damaged dead letter whose stored ID
is not a UUID or whose reason is not fixed, because it cannot be named as a dead
letter; omitted rows do not use up the limit, and `Counts` still counts them as
dead. Another value that cannot be read is listed as zero or empty.

A PostgreSQL database may default to `REPEATABLE READ` or `SERIALIZABLE`. The
queue claims at `READ COMMITTED` anyway, and repeats its own single statements
there after a conflict, so receivers do not fail. Your transactions keep the
isolation level you choose.

`Queue` is a `staffetta.Transport`:

```go
runWorker, err := worker.New("users", bus, queue, worker.Options{Queues: []string{"users"}})
```

## Handlers that can run twice

`FirstTime(ctx, tx, consumer, key)` records that a handler has processed
`key` for `consumer` inside the handler's own transaction. It returns `true`
when this transaction inserted the key, and `false` when a committed
transaction already recorded it. If the handler's transaction rolls back, the
key is not recorded and the next delivery runs again. An empty consumer or key
and a nil transaction are refused. So is a `*sql.DB`: the key would stay when the
handler fails, and the retry would skip work that never happened.

The same code is the runnable `Example_firstTime` in
`internal/sqltest/example_test.go`:

```go
db, err := sqlite.OpenMemory()
if err != nil {
	panic(err)
}
defer func() { _ = db.Close() }()
queue, err := sqlqueue.New(db, sqlqueue.SQLite, sqlqueue.Options{})
if err != nil {
	panic(err)
}
defer func() { _ = queue.Close() }()
ctx := context.Background()
if schemaErr := queue.CreateSchema(ctx); schemaErr != nil {
	panic(schemaErr)
}
if _, execErr := db.ExecContext(ctx, "CREATE TABLE effects (key TEXT PRIMARY KEY)"); execErr != nil {
	panic(execErr)
}
runner, err := persistence.NewRunner(db, sqlite.Dialect())
if err != nil {
	panic(err)
}

const key = "welcome:user-1"
runHandler := func() bool {
	var first bool
	runErr := runner.Run(ctx, sql.TxOptions{}, func(txCtx context.Context, tx *persistence.Tx) error {
		var firstErr error
		first, firstErr = queue.FirstTime(txCtx, tx, "welcome-email", key)
		if firstErr != nil {
			return firstErr
		}
		if !first {
			return nil
		}
		_, execErr := tx.ExecContext(txCtx, "INSERT INTO effects (key) VALUES (?)", key)
		return execErr
	})
	if runErr != nil {
		panic(runErr)
	}
	return first
}
fmt.Println("first delivery ran:", runHandler())
fmt.Println("second delivery ran:", runHandler())
// Output:
// first delivery ran: true
// second delivery ran: false
```

Awaiting another transaction's open insert waits, or returns a conflict error.
The tested concurrent results with 8 handlers recording the same key:

| Database and isolation | 1 runs | 7 skip | 7 conflict errors |
|---|---:|---:|---:|
| SQLite default | yes | yes | no |
| SQLite Serializable | yes | yes | no |
| PostgreSQL default | yes | yes | no |
| PostgreSQL Serializable | yes | no | yes (`40001`) |

On PostgreSQL with `Serializable`, the losing transaction gets SQLSTATE
`40001` (`persistence`'s `IsConflict` reports it). Returning the error is
enough: the worker retries the message, and the next attempt's `FirstTime`
returns `false` once the winner has committed. `internal/sqltest` proves this
with a real worker and a serializable conflict; the handler shape is:

```go
builder.Register(create, func(ctx context.Context, message createUser) (struct{}, error) {
	first, err := runner.RunValue(ctx, sql.TxOptions{Isolation: sql.LevelSerializable}, func(txCtx context.Context, tx *persistence.Tx) (bool, error) {
		isFirst, firstErr := queue.FirstTime(txCtx, tx, "welcome-email", "user:"+message.Name)
		if firstErr != nil {
			return false, firstErr // a serialization conflict: the worker retries
		}
		if !isFirst {
			return false, nil // another transaction committed this key: change nothing
		}
		if _, execErr := tx.ExecContext(txCtx, "INSERT INTO effects (key) VALUES ($1)", "user:"+message.Name); execErr != nil {
			return false, execErr
		}
		return true, nil
	})
	if err != nil {
		return struct{}{}, err
	}
	_ = first
	return struct{}{}, nil
})
```

`consumer` separates two handlers that receive the same event: they record
independent keys for the same `key`. A worker that stops after the handler's
commit and before `Ack` causes a redelivery; the second delivery gets `false`
and changes nothing.

## Cleaning up and operator calls

`ForgetProcessed(ctx, before)` deletes keys recorded before the given
application time and returns how many were deleted. It is never called
automatically. If a key is deleted while its message can still be retried or
replayed, the message runs again.

The operator calls match the memory transport and never return payloads or
headers:

- `Counts(ctx, queue)` returns `Waiting`, `Leased`, `Delayed` and `Dead` from the
  database clock.
- `DeadLetters(ctx, queue, limit)` requires a positive `limit` and returns at
  most that many dead letters, earliest dead-letter time first then ID, with
  ID, name, version, attempt, fixed reason and dead-letter time.
- `ReplayDeadLetters(ctx, queue, ids)` puts explicitly named dead letters back
  on the queue. It refuses an empty list or a duplicate ID, changes nothing when
  any named ID is not a dead letter on that queue, resets attempts to 0 (the next
  delivery is attempt 1) and keeps each ID. There is no "all" operation.

No error, log or `String` output contains a payload, a header value or a
connection string. Driver errors are wrapped with fixed context, and tests put
a marker text in payloads and headers to check it never appears.

## Differences taken from the tests

| Behaviour | SQLite | PostgreSQL |
|---|---|---|
| Another transaction is writing | `Receive` waits for the write lock with the caller's context and ends on time when the context ends; a ready message is delayed until the writer commits | `FOR UPDATE SKIP LOCKED` skips a locked row and delivers another ready row without waiting; a receiver with only locked rows ends on time when its context ends |
| The pool's only connection is in use | `Receive` waits for the connection with the caller's context and ends on time | The same |
| `Receive` cancelled during the claim | Protected claim loses nothing in 400 tries | The same; using the caller's context makes the lost-message test fail |
| Same ID sent twice inside a transaction | `ErrDuplicateMessage`; the transaction commits with the other rows | The same; the transaction stays usable after `ON CONFLICT DO NOTHING` |
| 8 concurrent `FirstTime` calls, default isolation | 1 runs, 7 skip | 1 runs, 7 skip |
| 8 concurrent `FirstTime` calls, Serializable | 1 runs, 7 skip | 1 runs, 7 get a conflict error (`40001`) |
| 8 goroutines run `CreateSchema` 5 times at once | Passes | Passes (transaction advisory lock; without a lock prototype saw `23505` on a system table) |
| A statement error inside a transaction | SQLite can end the whole transaction itself; Persistence reports its lost-transaction error, a plain `*sql.Tx` does not | The transaction aborts and refuses later statements (`25P02`) |
| Damaged stored row | Dead-lettered as `invalid_envelope`, also when it is the only message; next ready message delivered | The same |
| 8 receivers with a `REPEATABLE READ` or `SERIALIZABLE` database default | Does not apply | No errors |
| 2,000 messages, 8 receivers on two pools | No duplicates, nothing lost, leases respected | The same |
| Clock | SQLite's `unixepoch('subsec')` scaled to microseconds (millisecond resolution) | `clock_timestamp()` in microseconds; `now()` is not used |

## Testing

The tests that need drivers live in `internal/sqltest`, a separate module for
tests only (the `internal` path prevents importing it and it gets no tag). It
requires Persistence and its SQLite and PostgreSQL adapters at v0.1.0 and uses
`replace` to reach the local Staffetta module. The root module keeps no
`require` and no `replace`.

- `xdrun test` runs both modules. PostgreSQL tests skip with a clear message
  when `STAFFETTA_POSTGRES_DSN` is unset.
- `STAFFETTA_REQUIRE_POSTGRES=1` makes a missing DSN a failure.
- `xdrun test:postgres` starts a temporary `postgres:18-alpine` container on
  `127.0.0.1` with a random port, runs the tests with
  `STAFFETTA_POSTGRES_DSN` and `STAFFETTA_REQUIRE_POSTGRES=1`, and removes the
  container even when the tests fail.
- `internal/sqltest/example_test.go` holds the runnable examples for sending
  in a transaction and `FirstTime`.
