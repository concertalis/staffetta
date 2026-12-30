package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/sqlqueue"
)

// storedRow is a message written straight into the table, so a test can store
// what Publish would refuse.
type storedRow struct {
	id      any
	version any
	headers string
}

func insertStoredRow(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect, prefix string, row storedRow) {
	t.Helper()
	query := fmt.Sprintf(
		"INSERT INTO %smessages (queue, id, name, version, correlation_id, causation_id, content_type, created_at_us, attempt, visible_at_us, lease_token, dead_reason, dead_at_us, headers, trace_context, payload) VALUES (?, ?, 'jobs.run', ?, ?, ?, 'application/json', 1, 0, 0, '', '', 0, ?, ?, ?)",
		prefix,
	)
	related := uuid.New().String()
	_, err := db.ExecContext(
		context.Background(), rebindQuery(dialect, query),
		queueName, row.id, row.version, related, related, []byte(row.headers), []byte("null"), []byte("{}"),
	)
	if err != nil {
		t.Fatalf("insert stored row: %v", err)
	}
}

func wantCounts(t *testing.T, queue *sqlqueue.Queue, want sqlqueue.Counts) {
	t.Helper()
	counts, err := queue.Counts(context.Background(), queueName)
	if err != nil {
		t.Fatalf("Counts: %v", err)
	}
	if counts != want {
		t.Errorf("Counts = %+v, want %+v", counts, want)
	}
}

// No valid message follows the damaged one, so nothing else commits its move
// to the dead letters.
func TestDamagedRowAloneIsDeadLettered(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)
		id := uuid.New()
		insertStoredRow(t, db, dialect, prefix, storedRow{id: id.String(), version: 1, headers: "{not json"})
		if _, err := receiveWithin(t, queue, 300*time.Millisecond, time.Minute); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Receive error = %v, want deadline exceeded", err)
		}
		wantCounts(t, queue, sqlqueue.Counts{Dead: 1})
		letters, err := queue.DeadLetters(context.Background(), queueName, 10)
		if err != nil {
			t.Fatalf("DeadLetters: %v", err)
		}
		if len(letters) != 1 || letters[0].ID != id || letters[0].Reason != staffetta.ReasonInvalidEnvelope || letters[0].Attempt != 0 {
			t.Errorf("DeadLetters = %+v, want message %s as invalid_envelope with no attempt", letters, id)
		}
	})
}

// SQLite stores a value of any type in any column.
func TestSQLiteWrongColumnTypeDoesNotBlock(t *testing.T) {
	db := OpenSQLite(t, SQLitePath(t))
	queue, prefix := newQueue(t, db, sqlqueue.SQLite)
	textVersion := uuid.New()
	insertStoredRow(t, db, sqlqueue.SQLite, prefix, storedRow{id: textVersion.String(), version: "SECRETMARK", headers: "null"})
	insertStoredRow(t, db, sqlqueue.SQLite, prefix, storedRow{id: uuid.New().String(), version: 1.5, headers: "null"})
	insertStoredRow(t, db, sqlqueue.SQLite, prefix, storedRow{id: []byte{0xff, 0x00}, version: 1, headers: "null"})
	valid := uuid.New()
	if err := queue.Publish(context.Background(), queueName, testEnvelope(valid, "{}"), 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	delivery := mustReceive(t, queue, time.Minute)
	if delivery.Envelope.ID != valid {
		t.Errorf("delivery = %s, want %s", delivery.Envelope.ID, valid)
	}
	mustAck(t, queue, delivery.Lease)
	wantCounts(t, queue, sqlqueue.Counts{Dead: 3})
	letters, err := queue.DeadLetters(context.Background(), queueName, 10)
	if err != nil {
		t.Fatalf("DeadLetters: %v", err)
	}
	if len(letters) != 2 {
		t.Fatalf("DeadLetters = %+v, want the two with a readable ID", letters)
	}
	for _, letter := range letters {
		if letter.Version != 0 {
			t.Errorf("Version = %d, want 0 for an unreadable version", letter.Version)
		}
	}
	if err := queue.ReplayDeadLetters(context.Background(), queueName, []uuid.UUID{textVersion}); err != nil {
		t.Fatalf("ReplayDeadLetters: %v", err)
	}
	if _, err := receiveWithin(t, queue, 200*time.Millisecond, time.Minute); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Receive after replay = %v, want deadline exceeded", err)
	}
	wantCounts(t, queue, sqlqueue.Counts{Dead: 3})
}

func TestSQLiteDamagedVisibilityIsDeadLettered(t *testing.T) {
	db := OpenSQLite(t, SQLitePath(t))
	for name, value := range map[string]any{
		"text": "invalid time",
		"real": 4e15 + 0.5,
		"blob": []byte{0xff},
	} {
		t.Run(name, func(t *testing.T) {
			queue, prefix := newQueue(t, db, sqlqueue.SQLite)
			id := uuid.New()
			insertStoredRow(t, db, sqlqueue.SQLite, prefix, storedRow{id: id.String(), version: 1, headers: "null"})
			if _, err := db.ExecContext(t.Context(), "UPDATE "+prefix+"messages SET visible_at_us = ?", value); err != nil {
				t.Fatalf("damage visibility: %v", err)
			}
			wantDamagedDeadLetter(t, queue, id, 0)
		})
	}
}

func TestNegativeStoredAttemptIsDeadLettered(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)
		id := uuid.New()
		insertStoredRow(t, db, dialect, prefix, storedRow{id: id.String(), version: 1, headers: "null"})
		if _, err := db.ExecContext(t.Context(), "UPDATE "+prefix+"messages SET attempt = -1"); err != nil {
			t.Fatalf("damage attempt: %v", err)
		}
		wantDamagedDeadLetter(t, queue, id, -1)
	})
}

func wantDamagedDeadLetter(t *testing.T, queue *sqlqueue.Queue, id uuid.UUID, attempt int) {
	t.Helper()
	if _, err := receiveWithin(t, queue, 300*time.Millisecond, time.Minute); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Receive error = %v, want deadline exceeded", err)
	}
	wantCounts(t, queue, sqlqueue.Counts{Dead: 1})
	letters, err := queue.DeadLetters(t.Context(), queueName, 10)
	if err != nil {
		t.Fatalf("DeadLetters: %v", err)
	}
	if len(letters) != 1 || letters[0].ID != id || letters[0].Reason != staffetta.ReasonInvalidEnvelope || letters[0].Attempt != attempt {
		t.Errorf("DeadLetters = %+v, want message %s as invalid_envelope with unchanged attempt %d", letters, id, attempt)
	}
}

func TestDeadLettersLimitSkipsUnreadableRows(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)
		for index := range 130 {
			insertStoredRow(t, db, dialect, prefix, storedRow{id: fmt.Sprintf("bad-%03d", index), version: 1, headers: "null"})
		}
		// One shared time makes the ID break the tie: "bad-" sorts before "f".
		readable := make([]uuid.UUID, 0, 3)
		for index := range 3 {
			id := uuid.MustParse(fmt.Sprintf("ffffffff-0000-4000-8000-%012d", index))
			readable = append(readable, id)
			insertStoredRow(t, db, dialect, prefix, storedRow{id: id.String(), version: 1, headers: "null"})
		}
		if _, err := db.ExecContext(context.Background(), "UPDATE "+prefix+"messages SET dead_at_us = 5, dead_reason = 'permanent'"); err != nil {
			t.Fatalf("mark rows dead: %v", err)
		}
		for limit, want := range map[int]int{1: 1, 2: 2, 3: 3, 200: 3} {
			letters, err := queue.DeadLetters(context.Background(), queueName, limit)
			if err != nil {
				t.Fatalf("DeadLetters(%d): %v", limit, err)
			}
			if len(letters) != want {
				t.Errorf("DeadLetters(%d) returned %d, want %d", limit, len(letters), want)
				continue
			}
			for index, letter := range letters {
				if letter.ID != readable[index] {
					t.Errorf("DeadLetters(%d)[%d] = %s, want %s", limit, index, letter.ID, readable[index])
				}
			}
		}
	})
}

// PostgreSQL refuses a zero byte and invalid UTF-8 in text, and the failed
// statement ends the application's transaction. The queue refuses them first,
// on both databases.
func TestRefusedTextLeavesTransactionUsable(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		ctx := context.Background()
		publish := func(name string, change func(*staffetta.Envelope)) func(*sql.Tx) error {
			return func(tx *sql.Tx) error {
				envelope := testEnvelope(uuid.New(), "{}")
				if change != nil {
					change(&envelope)
				}
				return queue.In(tx).Publish(ctx, name, envelope, 0)
			}
		}
		firstTime := func(consumer, key string) func(*sql.Tx) error {
			return func(tx *sql.Tx) error {
				_, err := queue.FirstTime(ctx, tx, consumer, key)
				return err
			}
		}
		for name, call := range map[string]func(*sql.Tx) error{
			"queue zero byte":        publish("SECRETMARK\x00", nil),
			"queue invalid UTF-8":    publish("SECRETMARK\xff", nil),
			"content type zero byte": publish(queueName, func(e *staffetta.Envelope) { e.ContentType = "SECRETMARK\x00" }),
			"header invalid UTF-8":   publish(queueName, func(e *staffetta.Envelope) { e.Headers = map[string]string{"k": "SECRETMARK\xff"} }),
			"trace invalid UTF-8":    publish(queueName, func(e *staffetta.Envelope) { e.TraceContext = map[string]string{"SECRETMARK\xff": "v"} }),
			"consumer zero byte":     firstTime("SECRETMARK\x00", "key"),
			"key invalid UTF-8":      firstTime("consumer", "SECRETMARK\xff"),
		} {
			t.Run(name, func(t *testing.T) {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("begin: %v", err)
				}
				defer func() { _ = tx.Rollback() }()
				err = call(tx)
				if err == nil {
					t.Error("call succeeded, want a refusal")
				} else if strings.Contains(err.Error(), "SECRETMARK") {
					t.Errorf("error exposes the refused text: %v", err)
				}
				var one int
				if err := tx.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
					t.Errorf("transaction is not usable after the refusal: %v", err)
				}
			})
		}
	})
}

func TestLargeVersionAndAttemptAreStored(t *testing.T) {
	large := int64(3_000_000_000)
	if large >= math.MaxInt {
		t.Skip("requires an int that can hold 3 billion plus one")
	}
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		envelope := testEnvelope(uuid.New(), "{}")
		envelope.Version = int(large)
		envelope.Attempt = int(large)
		if err := queue.Publish(context.Background(), queueName, envelope, 0); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		delivery := mustReceive(t, queue, time.Minute)
		if delivery.Envelope.Version != envelope.Version || delivery.Envelope.Attempt != envelope.Attempt+1 {
			t.Errorf("version, attempt = %d, %d; want %d, %d", delivery.Envelope.Version, delivery.Envelope.Attempt, envelope.Version, envelope.Attempt+1)
		}
		mustAck(t, queue, delivery.Lease)
	})
}

// A key recorded outside a transaction stays when the handler fails, so the
// retry would skip work that never happened.
func TestFirstTimeRefusesDatabasePool(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)
		if first, err := queue.FirstTime(context.Background(), db, "consumer", "key"); err == nil || first {
			t.Errorf("FirstTime(*sql.DB) = %v, %v; want a refusal", first, err)
		}
		var keys int
		if err := db.QueryRowContext(context.Background(), "SELECT count(*) FROM "+prefix+"processed").Scan(&keys); err != nil {
			t.Fatalf("count keys: %v", err)
		}
		if keys != 0 {
			t.Errorf("%d keys recorded, want 0", keys)
		}
	})
}

// The database may use a stricter default isolation than READ COMMITTED.
func TestReceiversWithStrictDefaultIsolation(t *testing.T) {
	dsn := RequirePostgresDSN(t)
	for _, level := range []string{"repeatable%20read", "serializable"} {
		t.Run(level, func(t *testing.T) {
			db := OpenPostgres(t, dsn+"&default_transaction_isolation="+level)
			queue, _ := newQueue(t, db, sqlqueue.PostgreSQL)
			const messages = 400
			for range messages {
				if err := queue.Publish(context.Background(), queueName, testEnvelope(uuid.New(), "{}"), 0); err != nil {
					t.Fatalf("Publish: %v", err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			var acked atomic.Int64
			var group sync.WaitGroup
			for range 8 {
				group.Go(func() {
					for {
						delivery, err := queue.Receive(ctx, queueName, time.Minute)
						if err != nil {
							if ctx.Err() == nil {
								t.Errorf("Receive: %v", err)
							}
							return
						}
						if err := queue.Ack(context.WithoutCancel(ctx), delivery.Lease); err != nil {
							t.Errorf("Ack: %v", err)
						}
						if acked.Add(1) == messages {
							cancel()
						}
					}
				})
			}
			group.Wait()
			if got := acked.Load(); got != messages {
				t.Errorf("acked %d messages, want %d", got, messages)
			}
		})
	}
}

// Close wakes a waiting receiver but does not wait for it, so its connection
// is still in use for a moment. ClosingTransport must not call that a leak.
func TestWrapTransportWaitsForStoppingReceivers(t *testing.T) {
	db := OpenSQLite(t, SQLitePath(t))
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	release := time.AfterFunc(50*time.Millisecond, func() { _ = conn.Close() })
	defer release.Stop()
	wrapped := WrapTransport(&closedRecorder{}, db)
	if err := wrapped.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if inUse := wrapped.InUseAtClose(); inUse != 0 {
		t.Errorf("InUseAtClose = %d, want 0 after the receiver stopped", inUse)
	}
}

// openBusySQLite opens a database whose statements give up on SQLite's write
// lock after busy.
func openBusySQLite(t *testing.T, path string, busy time.Duration) *sql.DB {
	t.Helper()
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)", filepath.ToSlash(path), busy.Milliseconds())
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open SQLite database: %v", err)
	}
	CloseAtEnd(t, db)
	return db
}

// Another writer can hold SQLite's lock longer than the busy timeout. That is
// not a failure of Receive, which waits as long as its context allows.
func TestReceiveOutlastsSQLiteBusyTimeout(t *testing.T) {
	db := openBusySQLite(t, SQLitePath(t), 20*time.Millisecond)
	queue, _ := newQueue(t, db, sqlqueue.SQLite)
	id := uuid.New()
	if err := queue.Publish(context.Background(), queueName, testEnvelope(id, "{}"), 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	writer, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer func() { _ = writer.Close() }()
	if _, err := writer.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatalf("begin writer: %v", err)
	}

	start := time.Now()
	if _, err := receiveWithin(t, queue, 200*time.Millisecond, time.Minute); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Receive while locked = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("Receive returned after %v, want soon after 200ms", elapsed)
	}

	released := make(chan error, 1)
	time.AfterFunc(200*time.Millisecond, func() {
		_, err := writer.ExecContext(context.Background(), "ROLLBACK")
		released <- err
	})
	delivery := mustReceive(t, queue, time.Minute)
	if err := <-released; err != nil {
		t.Fatalf("release lock: %v", err)
	}
	if delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 {
		t.Errorf("delivery = %s attempt %d, want %s attempt 1", delivery.Envelope.ID, delivery.Envelope.Attempt, id)
	}
	mustAck(t, queue, delivery.Lease)
}
