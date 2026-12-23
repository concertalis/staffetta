package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/concertalis/persistence/postgres"
	"github.com/concertalis/persistence/sqlite"
	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/conformance"
	"github.com/concertalis/staffetta/sqlqueue"
)

const queueName = "jobs"

func testEnvelope(id uuid.UUID, payload string) staffetta.Envelope {
	if payload == "" {
		payload = "{}"
	}
	return staffetta.Envelope{
		ID:            id,
		Name:          "jobs.run",
		Version:       1,
		CorrelationID: id,
		CreatedAt:     time.Now().UTC(),
		ContentType:   "application/json",
		Headers:       map[string]string{"tenant": "acme"},
		TraceContext:  map[string]string{"traceparent": "00-trace"},
		Payload:       []byte(payload),
	}
}

func newUninitializedQueue(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect, prefix string) *sqlqueue.Queue {
	t.Helper()
	queue, err := sqlqueue.New(db, dialect, sqlqueue.Options{TablePrefix: prefix})
	if err != nil {
		t.Fatalf("sqlqueue.New: %v", err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	return queue
}

func newQueueWithPrefix(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect, prefix string) *sqlqueue.Queue {
	t.Helper()
	queue := newUninitializedQueue(t, db, dialect, prefix)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := queue.CreateSchema(ctx); err != nil {
		t.Fatalf("CreateSchema: %v", err)
	}
	return queue
}

func newQueue(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) (*sqlqueue.Queue, string) {
	t.Helper()
	prefix := Prefix()
	return newQueueWithPrefix(t, db, dialect, prefix), prefix
}

func forEachDialect(t *testing.T, test func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect)) {
	t.Helper()
	t.Run("sqlite", func(t *testing.T) {
		db := OpenSQLite(t, SQLitePath(t))
		test(t, db, sqlqueue.SQLite)
	})
	t.Run("postgres", func(t *testing.T) {
		db := RequirePostgres(t)
		test(t, db, sqlqueue.PostgreSQL)
	})
}

func receiveWithin(t *testing.T, queue *sqlqueue.Queue, limit, lease time.Duration) (staffetta.Delivery, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	return queue.Receive(ctx, queueName, lease)
}

func mustReceive(t *testing.T, queue *sqlqueue.Queue, lease time.Duration) staffetta.Delivery {
	t.Helper()
	delivery, err := receiveWithin(t, queue, 5*time.Second, lease)
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	return delivery
}

func mustAck(t *testing.T, queue *sqlqueue.Queue, lease staffetta.Lease) {
	t.Helper()
	if err := queue.Ack(context.Background(), lease); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

func rebindQuery(dialect sqlqueue.Dialect, query string) string {
	if dialect != sqlqueue.PostgreSQL {
		return query
	}
	var out strings.Builder
	index := 1
	for _, letter := range query {
		if letter == '?' {
			fmt.Fprintf(&out, "$%d", index)
			index++
			continue
		}
		out.WriteRune(letter)
	}
	return out.String()
}

func dbNowUS(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) int64 {
	t.Helper()
	query := "SELECT CAST(round(unixepoch('subsec') * 1000000) AS INTEGER)"
	if dialect == sqlqueue.PostgreSQL {
		query = "SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint"
	}
	var now int64
	if err := db.QueryRowContext(context.Background(), query).Scan(&now); err != nil {
		t.Fatalf("read database clock: %v", err)
	}
	return now
}

func TestConformanceSQLite(t *testing.T) {
	dir := t.TempDir()
	var mu sync.Mutex
	transports := make([]*ClosingTransport, 0, 20)
	conformance.Run(t, func() staffetta.Transport {
		prefix := Prefix()
		path := filepath.Join(dir, prefix+".db")
		db, err := sqlite.Open(path)
		if err != nil {
			panic(err)
		}
		queue, err := sqlqueue.New(db, sqlqueue.SQLite, sqlqueue.Options{TablePrefix: prefix})
		if err != nil {
			_ = db.Close()
			panic(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		err = queue.CreateSchema(ctx)
		cancel()
		if err != nil {
			_ = db.Close()
			panic(err)
		}
		wrapped := WrapTransport(queue, db)
		mu.Lock()
		transports = append(transports, wrapped)
		mu.Unlock()
		return wrapped
	}, conformance.RealTime{})
	mu.Lock()
	defer mu.Unlock()
	for _, transport := range transports {
		if inUse := transport.InUseAtClose(); inUse != 0 {
			t.Errorf("SQLite conformance transport closed with %d connection(s) in use", inUse)
		}
	}
}

func TestConformancePostgres(t *testing.T) {
	dsn := RequirePostgresDSN(t)
	var mu sync.Mutex
	transports := make([]*ClosingTransport, 0, 20)
	conformance.Run(t, func() staffetta.Transport {
		prefix := Prefix()
		db, err := postgres.Open(dsn)
		if err != nil {
			panic(err)
		}
		queue, err := sqlqueue.New(db, sqlqueue.PostgreSQL, sqlqueue.Options{TablePrefix: prefix})
		if err != nil {
			_ = db.Close()
			panic(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		err = queue.CreateSchema(ctx)
		cancel()
		if err != nil {
			_ = db.Close()
			panic(err)
		}
		wrapped := WrapTransport(queue, db)
		mu.Lock()
		transports = append(transports, wrapped)
		mu.Unlock()
		return wrapped
	}, conformance.RealTime{})
	mu.Lock()
	defer mu.Unlock()
	for _, transport := range transports {
		if inUse := transport.InUseAtClose(); inUse != 0 {
			t.Errorf("PostgreSQL conformance transport closed with %d connection(s) in use", inUse)
		}
	}
}

func TestReceiveCancelDuringClaimNeverLosesMessage(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		const tries = 400
		const longLease = 30 * time.Second
		for i := range tries {
			id := uuid.New()
			if err := queue.Publish(context.Background(), queueName, testEnvelope(id, "{}"), 0); err != nil {
				t.Fatalf("Publish iteration %d: %v", i, err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			type result struct {
				err      error
				delivery staffetta.Delivery
			}
			results := make(chan result, 1)
			started := make(chan struct{})
			go func() {
				close(started)
				delivery, err := queue.Receive(ctx, queueName, longLease)
				results <- result{delivery: delivery, err: err}
			}()
			<-started
			if delay := time.Duration(i%11) * 100 * time.Microsecond; delay > 0 {
				time.Sleep(delay)
			}
			cancel()
			got := <-results
			if got.err != nil {
				if !errors.Is(got.err, context.Canceled) {
					t.Fatalf("iteration %d: Receive error = %v, want context.Canceled or a delivery", i, got.err)
				}
				second, secondErr := receiveWithin(t, queue, 2*time.Second, longLease)
				if secondErr != nil {
					t.Fatalf("iteration %d: message lost after cancelled Receive: %v", i, secondErr)
				}
				if second.Envelope.ID != id || second.Envelope.Attempt != 1 {
					t.Fatalf("iteration %d: redelivery = id %s attempt %d, want %s attempt 1", i, second.Envelope.ID, second.Envelope.Attempt, id)
				}
				mustAck(t, queue, second.Lease)
				continue
			}
			if got.delivery.Envelope.ID != id || got.delivery.Envelope.Attempt != 1 {
				t.Fatalf("iteration %d: delivery = id %s attempt %d, want %s attempt 1", i, got.delivery.Envelope.ID, got.delivery.Envelope.Attempt, id)
			}
			mustAck(t, queue, got.delivery.Lease)
		}
	})
}

func TestReceiveEndsOnTimeWithOneConnectionPool(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) {
		path := SQLitePath(t)
		db, err := sqlite.Open(path, sqlite.WithMaxOpenConns(1))
		if err != nil {
			t.Fatalf("open SQLite: %v", err)
		}
		CloseAtEnd(t, db)
		runOnlyConnectionInUse(t, db, sqlqueue.SQLite)
	})
	t.Run("postgres", func(t *testing.T) {
		dsn := RequirePostgresDSN(t)
		db, err := postgres.Open(dsn, postgres.WithMaxOpenConns(1))
		if err != nil {
			t.Fatalf("open PostgreSQL: %v", err)
		}
		CloseAtEnd(t, db)
		runOnlyConnectionInUse(t, db, sqlqueue.PostgreSQL)
	})
}

func runOnlyConnectionInUse(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
	t.Helper()
	queue, _ := newQueue(t, db, dialect)
	id := uuid.New()
	if err := queue.Publish(context.Background(), queueName, testEnvelope(id, "{}"), 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var (
		recvErr error
		elapsed time.Duration
	)
	func() {
		conn, err := db.Conn(context.Background())
		if err != nil {
			t.Fatalf("acquire the only connection: %v", err)
		}
		defer func() { _ = conn.Close() }()
		begin := "BEGIN"
		if dialect == sqlqueue.SQLite {
			begin = "BEGIN IMMEDIATE"
		}
		if _, err := conn.ExecContext(context.Background(), begin); err != nil {
			t.Fatalf("begin on the only connection: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, recvErr = queue.Receive(ctx, queueName, 2*time.Second)
		elapsed = time.Since(start)
		if _, err := conn.ExecContext(context.Background(), "ROLLBACK"); err != nil {
			t.Errorf("rollback: %v", err)
		}
	}()
	if !errors.Is(recvErr, context.DeadlineExceeded) {
		t.Fatalf("Receive while the only connection was in use = %v, want DeadlineExceeded", recvErr)
	}
	if elapsed < 50*time.Millisecond || elapsed > time.Second {
		t.Errorf("Receive took %v, want it to end near the 100 ms context", elapsed)
	}
	delivery := mustReceive(t, queue, 2*time.Second)
	if delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 {
		t.Errorf("delivery after the connection was released = id %s attempt %d, want %s attempt 1", delivery.Envelope.ID, delivery.Envelope.Attempt, id)
	}
	mustAck(t, queue, delivery.Lease)
}

func TestReceiveEndsOnTimeWhileSQLiteWrites(t *testing.T) {
	db := OpenSQLite(t, SQLitePath(t))
	queue, _ := newQueue(t, db, sqlqueue.SQLite)
	id := uuid.New()
	if err := queue.Publish(context.Background(), queueName, testEnvelope(id, "{}"), 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if _, err := db.ExecContext(context.Background(), "CREATE TABLE writer_lock (id INTEGER)"); err != nil {
		t.Fatalf("create writer table: %v", err)
	}
	writer, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin writer transaction: %v", err)
	}
	if _, err := writer.ExecContext(context.Background(), "INSERT INTO writer_lock (id) VALUES (1)"); err != nil {
		_ = writer.Rollback()
		t.Fatalf("writer insert: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	start := time.Now()
	_, recvErr := queue.Receive(ctx, queueName, 2*time.Second)
	elapsed := time.Since(start)
	cancel()
	if rollbackErr := writer.Rollback(); rollbackErr != nil {
		t.Errorf("rollback writer: %v", rollbackErr)
	}
	if !errors.Is(recvErr, context.DeadlineExceeded) {
		t.Fatalf("Receive while SQLite is writing = %v, want DeadlineExceeded", recvErr)
	}
	if elapsed < 35*time.Millisecond || elapsed > time.Second {
		t.Errorf("Receive while SQLite is writing took %v, want it to end near 50 ms", elapsed)
	}
	delivery := mustReceive(t, queue, 2*time.Second)
	if delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 {
		t.Errorf("delivery after writer rolled back = id %s attempt %d, want %s attempt 1", delivery.Envelope.ID, delivery.Envelope.Attempt, id)
	}
	mustAck(t, queue, delivery.Lease)
}

func TestReceivePostgresSkipsLockedRow(t *testing.T) {
	db := RequirePostgres(t)
	queue, prefix := newQueue(t, db, sqlqueue.PostgreSQL)
	first := uuid.New()
	second := uuid.New()
	if err := queue.Publish(context.Background(), queueName, testEnvelope(first, "{}"), 0); err != nil {
		t.Fatalf("Publish first: %v", err)
	}
	if err := queue.Publish(context.Background(), queueName, testEnvelope(second, "{}"), 0); err != nil {
		t.Fatalf("Publish second: %v", err)
	}
	table := prefix + "messages"
	var lockedID string
	if err := db.QueryRowContext(context.Background(),
		"SELECT id FROM "+table+" WHERE queue = $1 AND dead_at_us = 0 ORDER BY visible_at_us, id LIMIT 1",
		queueName,
	).Scan(&lockedID); err != nil {
		t.Fatalf("find the first ready message: %v", err)
	}
	writer, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	var selected string
	if lockErr := writer.QueryRowContext(context.Background(),
		"SELECT id FROM "+table+" WHERE queue = $1 AND id = $2 FOR UPDATE", queueName, lockedID,
	).Scan(&selected); lockErr != nil {
		_ = writer.Rollback()
		t.Fatalf("lock first message: %v", lockErr)
	}
	if _, updateErr := writer.ExecContext(context.Background(),
		"UPDATE "+table+" SET attempt = attempt WHERE queue = $1 AND id = $2", queueName, lockedID,
	); updateErr != nil {
		_ = writer.Rollback()
		t.Fatalf("write locked message: %v", updateErr)
	}
	start := time.Now()
	delivery, err := receiveWithin(t, queue, time.Second, 2*time.Second)
	elapsed := time.Since(start)
	if err != nil {
		_ = writer.Rollback()
		t.Fatalf("Receive while another transaction locked the first row: %v", err)
	}
	if delivery.Envelope.ID.String() == lockedID {
		_ = writer.Rollback()
		t.Fatalf("Receive delivered the locked row %s", lockedID)
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("Receive waited %v for a locked row; want it to skip quickly", elapsed)
	}
	mustAck(t, queue, delivery.Lease)
	if rollbackErr := writer.Rollback(); rollbackErr != nil {
		t.Fatalf("rollback writer: %v", rollbackErr)
	}
	locked := mustReceive(t, queue, 2*time.Second)
	if locked.Envelope.ID.String() != lockedID {
		t.Errorf("delivery after the lock was released = %s, want %s", locked.Envelope.ID, lockedID)
	}
	mustAck(t, queue, locked.Lease)
}

func TestReceiveEndsOnTimeWhilePostgresWrites(t *testing.T) {
	db := RequirePostgres(t)
	queue, prefix := newQueue(t, db, sqlqueue.PostgreSQL)
	id := uuid.New()
	if err := queue.Publish(context.Background(), queueName, testEnvelope(id, "{}"), 0); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	table := prefix + "messages"
	writer, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	if _, err := writer.ExecContext(context.Background(),
		"SELECT id FROM "+table+" WHERE queue = $1 FOR UPDATE", queueName,
	); err != nil {
		_ = writer.Rollback()
		t.Fatalf("lock row: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	start := time.Now()
	_, recvErr := queue.Receive(ctx, queueName, 2*time.Second)
	elapsed := time.Since(start)
	cancel()
	if rollbackErr := writer.Rollback(); rollbackErr != nil {
		t.Errorf("rollback writer: %v", rollbackErr)
	}
	if !errors.Is(recvErr, context.DeadlineExceeded) {
		t.Fatalf("Receive while PostgreSQL holds the row = %v, want DeadlineExceeded", recvErr)
	}
	if elapsed < 50*time.Millisecond || elapsed > time.Second {
		t.Errorf("Receive while PostgreSQL is writing took %v, want it to end near 100 ms", elapsed)
	}
	delivery := mustReceive(t, queue, 2*time.Second)
	if delivery.Envelope.ID != id {
		t.Errorf("delivery after unlock = %s, want %s", delivery.Envelope.ID, id)
	}
	mustAck(t, queue, delivery.Lease)
}

func TestRestartSurvivesQueueAndDatabaseClose(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) {
		path := SQLitePath(t)
		prefix := Prefix()
		db1, err := sqlite.Open(path)
		if err != nil {
			t.Fatalf("first SQLite open: %v", err)
		}
		queue1 := newUninitializedQueue(t, db1, sqlqueue.SQLite, prefix)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		if err := queue1.CreateSchema(ctx); err != nil {
			cancel()
			_ = db1.Close()
			t.Fatalf("CreateSchema: %v", err)
		}
		cancel()
		id := uuid.New()
		if err := queue1.Publish(context.Background(), queueName, testEnvelope(id, `{"kept":true}`), 0); err != nil {
			_ = db1.Close()
			t.Fatalf("Publish: %v", err)
		}
		if err := queue1.Close(); err != nil {
			t.Fatalf("Close queue: %v", err)
		}
		if err := db1.PingContext(context.Background()); err != nil {
			t.Errorf("queue.Close closed the database: %v", err)
		}
		if err := db1.Close(); err != nil {
			t.Fatalf("close first database: %v", err)
		}
		db2 := OpenSQLite(t, path)
		queue2 := newQueueWithPrefix(t, db2, sqlqueue.SQLite, prefix)
		delivery := mustReceive(t, queue2, 2*time.Second)
		if delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 || string(delivery.Envelope.Payload) != `{"kept":true}` {
			t.Errorf("delivery after restart = id %s attempt %d payload %s", delivery.Envelope.ID, delivery.Envelope.Attempt, delivery.Envelope.Payload)
		}
		mustAck(t, queue2, delivery.Lease)
	})
	t.Run("postgres", func(t *testing.T) {
		dsn := RequirePostgresDSN(t)
		prefix := Prefix()
		db1, err := postgres.Open(dsn)
		if err != nil {
			t.Fatalf("first PostgreSQL open: %v", err)
		}
		queue1 := newUninitializedQueue(t, db1, sqlqueue.PostgreSQL, prefix)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		if err := queue1.CreateSchema(ctx); err != nil {
			cancel()
			_ = db1.Close()
			t.Fatalf("CreateSchema: %v", err)
		}
		cancel()
		id := uuid.New()
		if err := queue1.Publish(context.Background(), queueName, testEnvelope(id, `{"kept":true}`), 0); err != nil {
			_ = db1.Close()
			t.Fatalf("Publish: %v", err)
		}
		if err := queue1.Close(); err != nil {
			t.Fatalf("Close queue: %v", err)
		}
		if err := db1.PingContext(context.Background()); err != nil {
			t.Errorf("queue.Close closed the database: %v", err)
		}
		if err := db1.Close(); err != nil {
			t.Fatalf("close first database: %v", err)
		}
		db2 := OpenPostgres(t, dsn)
		queue2 := newQueueWithPrefix(t, db2, sqlqueue.PostgreSQL, prefix)
		delivery := mustReceive(t, queue2, 2*time.Second)
		if delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 || string(delivery.Envelope.Payload) != `{"kept":true}` {
			t.Errorf("delivery after restart = id %s attempt %d payload %s", delivery.Envelope.ID, delivery.Envelope.Attempt, delivery.Envelope.Payload)
		}
		mustAck(t, queue2, delivery.Lease)
	})
}

func TestUnackedLeaseReturnsMessage(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		id := uuid.New()
		if err := queue.Publish(context.Background(), queueName, testEnvelope(id, "{}"), 0); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		first := mustReceive(t, queue, 120*time.Millisecond)
		if first.Envelope.ID != id || first.Envelope.Attempt != 1 {
			t.Fatalf("first delivery = id %s attempt %d", first.Envelope.ID, first.Envelope.Attempt)
		}
		// Simulate a worker that stopped after its handler and before Ack.
		time.Sleep(180 * time.Millisecond)
		second := mustReceive(t, queue, 2*time.Second)
		if second.Envelope.ID != id || second.Envelope.Attempt != 2 {
			t.Errorf("second delivery = id %s attempt %d, want %s attempt 2", second.Envelope.ID, second.Envelope.Attempt, id)
		}
		if second.Lease == first.Lease {
			t.Error("redelivery reused the lease token")
		}
		mustAck(t, queue, second.Lease)
		counts, err := queue.Counts(context.Background(), queueName)
		if err != nil {
			t.Fatalf("Counts: %v", err)
		}
		if counts != (sqlqueue.Counts{}) {
			t.Errorf("Counts after Ack = %+v, want zero", counts)
		}
	})
}

func TestConcurrentReceiversOnTwoPools(t *testing.T) {
	const messageCount = 2000
	t.Run("sqlite", func(t *testing.T) {
		path := SQLitePath(t)
		db1 := OpenSQLite(t, path)
		db2 := OpenSQLite(t, path)
		runConcurrentReceivers(t, db1, db2, sqlqueue.SQLite, messageCount)
	})
	t.Run("postgres", func(t *testing.T) {
		dsn := RequirePostgresDSN(t)
		db1 := OpenPostgres(t, dsn)
		db2 := OpenPostgres(t, dsn)
		runConcurrentReceivers(t, db1, db2, sqlqueue.PostgreSQL, messageCount)
	})
}

func runConcurrentReceivers(t *testing.T, db1, db2 *sql.DB, dialect sqlqueue.Dialect, messageCount int) {
	t.Helper()
	prefix := Prefix()
	queue1 := newQueueWithPrefix(t, db1, dialect, prefix)
	queue2 := newQueueWithPrefix(t, db2, dialect, prefix)
	publishCtx, cancelPublish := context.WithTimeout(context.Background(), 60*time.Second)
	for range messageCount {
		if err := queue1.Publish(publishCtx, queueName, testEnvelope(uuid.New(), `{"n":1}`), 0); err != nil {
			cancelPublish()
			t.Fatalf("Publish: %v", err)
		}
	}
	cancelPublish()

	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	deliveries := make(chan staffetta.Delivery, messageCount)
	errs := make(chan error, 8)
	var wg sync.WaitGroup
	for index := range 8 {
		queue := queue1
		if index%2 == 1 {
			queue = queue2
		}
		wg.Go(func() {
			for {
				delivery, err := queue.Receive(runCtx, queueName, 30*time.Second)
				if err != nil {
					if runCtx.Err() != nil {
						return
					}
					select {
					case errs <- err:
					default:
					}
					return
				}
				select {
				case deliveries <- delivery:
				case <-runCtx.Done():
					return
				}
			}
		})
	}

	received := make([]staffetta.Delivery, 0, messageCount)
	deadline := time.NewTimer(60 * time.Second)
	defer deadline.Stop()
	for len(received) < messageCount {
		select {
		case delivery := <-deliveries:
			received = append(received, delivery)
		case err := <-errs:
			cancelRun()
			wg.Wait()
			t.Fatalf("receiver: %v", err)
		case <-deadline.C:
			cancelRun()
			wg.Wait()
			t.Fatalf("timed out after %d of %d messages", len(received), messageCount)
		}
	}
	cancelRun()
	wg.Wait()

	seen := make(map[uuid.UUID]struct{}, messageCount)
	for _, delivery := range received {
		if _, duplicate := seen[delivery.Envelope.ID]; duplicate {
			t.Errorf("message %s was delivered twice while its lease was valid", delivery.Envelope.ID)
		}
		seen[delivery.Envelope.ID] = struct{}{}
		if delivery.Envelope.Attempt != 1 {
			t.Errorf("message %s attempt = %d, want 1", delivery.Envelope.ID, delivery.Envelope.Attempt)
		}
	}
	if len(seen) != messageCount {
		t.Errorf("unique messages delivered = %d, want %d", len(seen), messageCount)
	}
	for _, delivery := range received {
		if err := queue1.Ack(context.Background(), delivery.Lease); err != nil {
			t.Errorf("Ack %s: %v", delivery.Envelope.ID, err)
		}
	}
	counts, err := queue1.Counts(context.Background(), queueName)
	if err != nil {
		t.Fatalf("Counts: %v", err)
	}
	if counts != (sqlqueue.Counts{}) {
		t.Errorf("Counts after all messages were acknowledged = %+v, want zero", counts)
	}
}

func TestCreateSchemaConcurrent(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		prefix := Prefix()
		queue := newUninitializedQueue(t, db, dialect, prefix)
		errs := make(chan error, 8*5)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				<-start
				for range 5 {
					ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
					err := queue.CreateSchema(ctx)
					cancel()
					if err != nil {
						errs <- err
					}
				}
			})
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Errorf("CreateSchema: %v", err)
		}
		id := uuid.New()
		if err := queue.Publish(context.Background(), queueName, testEnvelope(id, "{}"), 0); err != nil {
			t.Fatalf("Publish after concurrent schema creation: %v", err)
		}
		delivery := mustReceive(t, queue, 2*time.Second)
		if delivery.Envelope.ID != id {
			t.Errorf("delivery = %s, want %s", delivery.Envelope.ID, id)
		}
		mustAck(t, queue, delivery.Lease)
	})
}

func TestLeasesAndDelaysUseDatabaseClock(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		id := uuid.New()
		envelope := testEnvelope(id, "{}")
		envelope.CreatedAt = time.Date(1999, 12, 31, 23, 59, 59, 0, time.UTC)
		if err := queue.Publish(context.Background(), queueName, envelope, 100*time.Millisecond); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if _, err := receiveWithin(t, queue, 30*time.Millisecond, 2*time.Second); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Receive before the delay ended = %v, want DeadlineExceeded", err)
		}
		time.Sleep(120 * time.Millisecond)
		delivery := mustReceive(t, queue, 2*time.Second)
		if delivery.Envelope.ID != id {
			t.Fatalf("delivery = %s, want %s", delivery.Envelope.ID, id)
		}
		if !delivery.Envelope.CreatedAt.Equal(envelope.CreatedAt) {
			t.Errorf("CreatedAt = %v, want %v", delivery.Envelope.CreatedAt, envelope.CreatedAt)
		}
		before := dbNowUS(t, db, dialect)
		expires, err := queue.Extend(context.Background(), delivery.Lease, 2*time.Second)
		if err != nil {
			t.Fatalf("Extend: %v", err)
		}
		after := dbNowUS(t, db, dialect)
		expiresUS := expires.UnixMicro()
		if expiresUS < before+1_500_000 || expiresUS > after+2_500_000 {
			t.Errorf("Extend expiry %d is not about two seconds after the database clock (%d..%d)", expiresUS, before, after)
		}
		mustAck(t, queue, delivery.Lease)
	})
}

func TestDamagedRowIsDeadLetteredAndDoesNotBlock(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)
		damagedID := uuid.New()
		insert := fmt.Sprintf(
			"INSERT INTO %smessages (queue, id, name, version, correlation_id, causation_id, content_type, created_at_us, attempt, visible_at_us, lease_token, dead_reason, dead_at_us, headers, trace_context, payload) VALUES (?, ?, 'jobs.run', 1, ?, ?, 'application/json', 1, 0, 0, '', '', 0, ?, ?, ?)",
			prefix,
		)
		_, err := db.ExecContext(
			context.Background(),
			rebindQuery(dialect, insert),
			queueName,
			damagedID.String(),
			damagedID.String(),
			damagedID.String(),
			[]byte("{not json"),
			[]byte("null"),
			[]byte("{}"),
		)
		if err != nil {
			t.Fatalf("insert damaged row: %v", err)
		}
		_, err = db.ExecContext(
			context.Background(),
			rebindQuery(dialect, insert),
			queueName,
			"not-a-uuid",
			damagedID.String(),
			damagedID.String(),
			[]byte("null"),
			[]byte("null"),
			[]byte("{}"),
		)
		if err != nil {
			t.Fatalf("insert damaged row with invalid ID: %v", err)
		}
		validID := uuid.New()
		if publishErr := queue.Publish(context.Background(), queueName, testEnvelope(validID, "{}"), 0); publishErr != nil {
			t.Fatalf("Publish valid message: %v", publishErr)
		}
		delivery := mustReceive(t, queue, 2*time.Second)
		if delivery.Envelope.ID != validID {
			t.Errorf("delivery = %s, want valid message %s", delivery.Envelope.ID, validID)
		}
		mustAck(t, queue, delivery.Lease)

		counts, err := queue.Counts(context.Background(), queueName)
		if err != nil {
			t.Fatalf("Counts: %v", err)
		}
		if counts != (sqlqueue.Counts{Dead: 2}) {
			t.Errorf("Counts = %+v, want two dead letters", counts)
		}
		letters, err := queue.DeadLetters(context.Background(), queueName, 10)
		if err != nil {
			t.Fatalf("DeadLetters: %v", err)
		}
		if len(letters) != 1 || letters[0].ID != damagedID || letters[0].Reason != staffetta.ReasonInvalidEnvelope {
			t.Errorf("DeadLetters = %+v, want damaged message %s with invalid_envelope", letters, damagedID)
		}
		nextID := uuid.New()
		if err := queue.Publish(context.Background(), queueName, testEnvelope(nextID, "{}"), 0); err != nil {
			t.Fatalf("Publish after damaged row: %v", err)
		}
		next := mustReceive(t, queue, 2*time.Second)
		if next.Envelope.ID != nextID {
			t.Errorf("next delivery = %s, want %s", next.Envelope.ID, nextID)
		}
		mustAck(t, queue, next.Lease)
	})
}

func TestErrorsAndOperatorViewsDoNotExposeSecrets(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		const marker = "SECRET-MARKER-918273"
		envelope := testEnvelope(uuid.New(), `{"payload":"`+marker+`"}`)
		envelope.Headers = map[string]string{"x-secret": marker}
		envelope.TraceContext = map[string]string{"traceparent": marker}
		if err := queue.Publish(context.Background(), queueName, envelope, 0); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		duplicateErr := queue.Publish(context.Background(), queueName, envelope, 0)
		if !errors.Is(duplicateErr, staffetta.ErrDuplicateMessage) {
			t.Fatalf("duplicate Publish = %v, want ErrDuplicateMessage", duplicateErr)
		}
		delivery := mustReceive(t, queue, 2*time.Second)
		if string(delivery.Envelope.Payload) != `{"payload":"`+marker+`"}` || delivery.Envelope.Headers["x-secret"] != marker {
			t.Error("marked payload or header was not preserved")
		}
		errorCalls := []struct {
			err error
		}{
			{err: duplicateErr},
			{err: queue.Publish(context.Background(), queueName, envelope, -time.Second)},
			{err: queue.Retry(context.Background(), delivery.Lease, -time.Second)},
			{err: queue.DeadLetter(context.Background(), delivery.Lease, "bad-reason")},
		}
		mustAck(t, queue, delivery.Lease)
		errorCalls = append(errorCalls, struct{ err error }{err: queue.Ack(context.Background(), delivery.Lease)})
		for _, call := range errorCalls {
			if call.err == nil {
				t.Fatal("expected an error")
			}
			text := fmt.Sprintf("%v %+v %#v", call.err, call.err, call.err)
			if strings.Contains(text, marker) {
				t.Errorf("error text leaked the marker: %s", text)
			}
		}
		letters, err := queue.DeadLetters(context.Background(), queueName, 10)
		if err != nil {
			t.Fatalf("DeadLetters: %v", err)
		}
		if text := fmt.Sprintf("%+v", letters); strings.Contains(text, marker) {
			t.Errorf("DeadLetters rendered the marker: %s", text)
		}
		counts, err := queue.Counts(context.Background(), queueName)
		if err != nil {
			t.Fatalf("Counts: %v", err)
		}
		if text := fmt.Sprintf("%+v", counts); strings.Contains(text, marker) {
			t.Errorf("Counts rendered the marker: %s", text)
		}
		if err := queue.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		closedErr := queue.Publish(context.Background(), queueName, envelope, 0)
		if text := fmt.Sprintf("%v", closedErr); strings.Contains(text, marker) {
			t.Errorf("closed error leaked the marker: %s", text)
		}
	})
}
