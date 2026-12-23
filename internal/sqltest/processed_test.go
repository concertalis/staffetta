package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/concertalis/persistence"
	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/sqlqueue"
	"github.com/concertalis/staffetta/worker"
)

func firstTimeCounts(t *testing.T, dialect sqlqueue.Dialect, db *sql.DB, queue *sqlqueue.Queue, prefix string, isolation sql.IsolationLevel) (ran, skipped, conflicts, failures int) {
	t.Helper()
	consumer := "handler:" + uuid.New().String()
	key := uuid.New().String()
	options := sql.TxOptions{Isolation: isolation}
	start := make(chan struct{})
	ranCh := make(chan struct{}, 8)
	skippedCh := make(chan struct{}, 8)
	conflictCh := make(chan struct{}, 8)
	failureCh := make(chan error, 8)
	serializablePostgres := dialect == sqlqueue.PostgreSQL && isolation == sql.LevelSerializable
	var snapshots sync.WaitGroup
	if serializablePostgres {
		snapshots.Add(8)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			<-start
			first, err := runFirstTime(db, dialect, queue, prefix, consumer, key, options, &snapshots, serializablePostgres)
			if err != nil {
				if serializablePostgres && persistenceDialect(dialect).IsConflict(err) {
					conflictCh <- struct{}{}
					return
				}
				failureCh <- err
				return
			}
			if first {
				ranCh <- struct{}{}
			} else {
				skippedCh <- struct{}{}
			}
		})
	}
	close(start)
	wg.Wait()
	return len(ranCh), len(skippedCh), len(conflictCh), len(failureCh)
}

func runFirstTime(db *sql.DB, dialect sqlqueue.Dialect, queue *sqlqueue.Queue, prefix, consumer, key string, options sql.TxOptions, snapshots *sync.WaitGroup, waitForSnapshots bool) (bool, error) {
	runner, err := persistence.NewRunner(db, persistenceDialect(dialect))
	if err != nil {
		return false, err
	}
	return runner.RunValue(context.Background(), options, func(ctx context.Context, tx *persistence.Tx) (bool, error) {
		if waitForSnapshots {
			// Establish each serializable snapshot before any insert, so the
			// eight handlers really run at once.
			var count int
			if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+prefix+"processed").Scan(&count); err != nil {
				return false, err
			}
			snapshots.Done()
			snapshots.Wait()
		}
		return queue.FirstTime(ctx, tx, consumer, key)
	})
}

func TestFirstTimeConcurrent(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)

		ran, skipped, conflicts, failures := firstTimeCounts(t, dialect, db, queue, prefix, sql.LevelDefault)
		if failures != 0 {
			t.Errorf("default isolation had %d error(s)", failures)
		}
		if ran != 1 || skipped != 7 || conflicts != 0 {
			t.Errorf("default isolation: ran=%d skipped=%d conflicts=%d, want 1, 7, 0", ran, skipped, conflicts)
		}

		ran, skipped, conflicts, failures = firstTimeCounts(t, dialect, db, queue, prefix, sql.LevelSerializable)
		if failures != 0 {
			t.Errorf("Serializable had %d error(s)", failures)
		}
		if dialect == sqlqueue.PostgreSQL {
			if ran != 1 || skipped != 0 || conflicts != 7 {
				t.Errorf("PostgreSQL Serializable: ran=%d skipped=%d conflicts=%d, want 1, 0, 7", ran, skipped, conflicts)
			}
		} else if ran != 1 || skipped != 7 || conflicts != 0 {
			t.Errorf("SQLite Serializable: ran=%d skipped=%d conflicts=%d, want 1, 7, 0", ran, skipped, conflicts)
		}
	})
}

func TestFirstTimeRollbackThenSecondDelivery(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)
		runner, err := persistence.NewRunner(db, persistenceDialect(dialect))
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		consumer := "effects"
		key := uuid.New().String()
		rollback := errors.New("rollback the handler changes")
		runErr := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
			first, firstErr := queue.FirstTime(ctx, tx, consumer, key)
			if firstErr != nil {
				return firstErr
			}
			if !first {
				return errors.New("first FirstTime returned false")
			}
			return rollback
		})
		if !errors.Is(runErr, rollback) {
			t.Fatalf("first Run = %v, want rollback error", runErr)
		}
		var count int
		if err := db.QueryRowContext(context.Background(), rebindQuery(dialect, "SELECT COUNT(*) FROM "+prefix+"processed WHERE consumer = ? AND key = ?"), consumer, key).Scan(&count); err != nil {
			t.Fatalf("count processed keys: %v", err)
		}
		if count != 0 {
			t.Errorf("processed keys after rollback = %d, want 0", count)
		}

		var firstAgain, third bool
		if err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
			var firstErr error
			firstAgain, firstErr = queue.FirstTime(ctx, tx, consumer, key)
			return firstErr
		}); err != nil {
			t.Fatalf("second Run: %v", err)
		}
		if !firstAgain {
			t.Error("FirstTime after rollback = false, want true")
		}
		if err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
			var firstErr error
			third, firstErr = queue.FirstTime(ctx, tx, consumer, key)
			return firstErr
		}); err != nil {
			t.Fatalf("third Run: %v", err)
		}
		if third {
			t.Error("FirstTime after commit = true, want false")
		}
	})
}

func TestFirstTimeTwoConsumersSameKey(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		runner, err := persistence.NewRunner(db, persistenceDialect(dialect))
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		key := uuid.New().String()
		results := make(map[string]bool)
		for _, round := range []string{"first", "second"} {
			for _, consumer := range []string{"email", "audit"} {
				var first bool
				if err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
					var firstErr error
					first, firstErr = queue.FirstTime(ctx, tx, consumer, key)
					return firstErr
				}); err != nil {
					t.Fatalf("%s round, consumer %s: %v", round, consumer, err)
				}
				results[round+":"+consumer] = first
			}
		}
		for _, consumer := range []string{"email", "audit"} {
			if !results["first:"+consumer] {
				t.Errorf("first round for %s = false, want true", consumer)
			}
			if results["second:"+consumer] {
				t.Errorf("second round for %s = true, want false", consumer)
			}
		}
	})
}

func TestFirstTimeValidationAndForgetProcessed(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)
		runner, runnerErr := persistence.NewRunner(db, persistenceDialect(dialect))
		if runnerErr != nil {
			t.Fatalf("NewRunner: %v", runnerErr)
		}
		key := uuid.New().String()
		consumer := "handler"
		if err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
			if _, nilErr := queue.FirstTime(ctx, nil, consumer, key); nilErr == nil {
				return errors.New("FirstTime with a nil transaction returned nil error")
			}
			if _, emptyConsumer := queue.FirstTime(ctx, tx, "", key); emptyConsumer == nil {
				return errors.New("FirstTime with an empty consumer returned nil error")
			}
			if _, emptyKey := queue.FirstTime(ctx, tx, consumer, ""); emptyKey == nil {
				return errors.New("FirstTime with an empty key returned nil error")
			}
			first, firstErr := queue.FirstTime(ctx, tx, consumer, key)
			if firstErr != nil {
				return firstErr
			}
			if !first {
				return errors.New("FirstTime after refused calls returned false")
			}
			return nil
		}); err != nil {
			t.Fatalf("Run: %v", err)
		}
		deleted, err := queue.ForgetProcessed(context.Background(), time.Now().Add(time.Hour))
		if err != nil {
			t.Fatalf("ForgetProcessed: %v", err)
		}
		if deleted != 1 {
			t.Errorf("ForgetProcessed deleted %d keys, want 1", deleted)
		}
		var count int
		if queryErr := db.QueryRowContext(context.Background(), rebindQuery(dialect, "SELECT COUNT(*) FROM "+prefix+"processed")).Scan(&count); queryErr != nil {
			t.Fatalf("count processed keys: %v", queryErr)
		}
		if count != 0 {
			t.Errorf("processed keys after forgetting = %d, want 0", count)
		}
		var firstAgain bool
		if runErr := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
			var firstErr error
			firstAgain, firstErr = queue.FirstTime(ctx, tx, consumer, key)
			return firstErr
		}); runErr != nil {
			t.Fatalf("Run after forget: %v", runErr)
		}
		if !firstAgain {
			t.Error("FirstTime after ForgetProcessed = false, want true")
		}
		deleted, err = queue.ForgetProcessed(context.Background(), time.Unix(0, 0).UTC())
		if err != nil {
			t.Fatalf("ForgetProcessed with an old time: %v", err)
		}
		if deleted != 0 {
			t.Errorf("ForgetProcessed with an old time deleted %d keys, want 0", deleted)
		}
	})
}

type dropFirstAck struct {
	staffetta.Transport
	droppedCh chan struct{}
	mu        sync.Mutex
	dropped   bool
}

func newDropFirstAck(inner staffetta.Transport) *dropFirstAck {
	return &dropFirstAck{Transport: inner, droppedCh: make(chan struct{})}
}

func (d *dropFirstAck) Ack(ctx context.Context, lease staffetta.Lease) error {
	d.mu.Lock()
	if !d.dropped {
		d.dropped = true
		d.mu.Unlock()
		close(d.droppedCh)
		return nil
	}
	d.mu.Unlock()
	return d.Transport.Ack(ctx, lease)
}

func TestWorkerStopsBeforeAckAndSecondDeliveryChangesNothing(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)
		runner, runnerErr := persistence.NewRunner(db, persistenceDialect(dialect))
		if runnerErr != nil {
			t.Fatalf("NewRunner: %v", runnerErr)
		}
		effectsTable := prefix + "effects"
		if _, err := db.ExecContext(context.Background(), "CREATE TABLE "+effectsTable+" (key TEXT PRIMARY KEY)"); err != nil {
			t.Fatalf("create effects table: %v", err)
		}
		consumer := "effects-handler"
		key := "effect:" + uuid.New().String()
		sender, senderErr := staffetta.NewSender(queue, staffetta.DefaultEnvelopeOptions())
		if senderErr != nil {
			t.Fatalf("NewSender: %v", senderErr)
		}
		if _, sendErr := sender.Send(context.Background(), createUserContract, createUser{Name: "Alice"}, staffetta.SendOptions{}); sendErr != nil {
			t.Fatalf("Send: %v", sendErr)
		}

		firsts := make(chan bool, 2)
		attempts := make(chan int, 2)
		builder := staffetta.NewBuilder()
		builder.Register(createUserContract, func(ctx context.Context, _ createUser) (struct{}, error) {
			first, runErr := runner.RunValue(ctx, sql.TxOptions{}, func(txCtx context.Context, tx *persistence.Tx) (bool, error) {
				isFirst, firstErr := queue.FirstTime(txCtx, tx, consumer, key)
				if firstErr != nil {
					return false, firstErr
				}
				if !isFirst {
					return false, nil
				}
				if _, execErr := tx.ExecContext(txCtx, rebindQuery(dialect, "INSERT INTO "+effectsTable+" (key) VALUES (?)"), key); execErr != nil {
					return false, execErr
				}
				return true, nil
			})
			if runErr != nil {
				return struct{}{}, runErr
			}
			info, _ := staffetta.MessageInfoFrom(ctx)
			firsts <- first
			attempts <- info.Attempt
			return struct{}{}, nil
		})
		bus, buildErr := builder.Build()
		if buildErr != nil {
			t.Fatalf("Build: %v", buildErr)
		}

		wrapped := newDropFirstAck(queue)
		firstWorker, newErr := worker.New("effectsone", bus, wrapped, worker.Options{
			Queues: []string{queueName},
			Lease:  150 * time.Millisecond,
		})
		if newErr != nil {
			t.Fatalf("first worker.New: %v", newErr)
		}
		firstCtx, cancelFirst := context.WithCancel(context.Background())
		firstDone := make(chan error, 1)
		go func() { firstDone <- firstWorker.Run(firstCtx) }()
		select {
		case attempt := <-attempts:
			if attempt != 1 {
				t.Errorf("first delivery attempt = %d, want 1", attempt)
			}
		case <-time.After(5 * time.Second):
			cancelFirst()
			t.Fatal("timed out waiting for the first delivery")
		}
		select {
		case <-wrapped.droppedCh:
		case <-time.After(5 * time.Second):
			cancelFirst()
			t.Fatal("timed out waiting for the first Ack to be dropped")
		}
		if first := <-firsts; !first {
			t.Error("first delivery FirstTime = false, want true")
		}
		cancelFirst()
		if runErr := <-firstDone; runErr != nil {
			t.Errorf("first worker.Run: %v", runErr)
		}

		secondWorker, newErr := worker.New("effectstwo", bus, queue, worker.Options{
			Queues: []string{queueName},
			Lease:  150 * time.Millisecond,
		})
		if newErr != nil {
			t.Fatalf("second worker.New: %v", newErr)
		}
		secondCtx, cancelSecond := context.WithCancel(context.Background())
		secondDone := make(chan error, 1)
		go func() { secondDone <- secondWorker.Run(secondCtx) }()
		select {
		case attempt := <-attempts:
			if attempt != 2 {
				t.Errorf("second delivery attempt = %d, want 2", attempt)
			}
		case <-time.After(5 * time.Second):
			cancelSecond()
			t.Fatal("timed out waiting for the second delivery")
		}
		if first := <-firsts; first {
			t.Error("second delivery FirstTime = true, want false")
		}
		cancelSecond()
		if runErr := <-secondDone; runErr != nil {
			t.Errorf("second worker.Run: %v", runErr)
		}

		var effectsCount int
		if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM "+effectsTable).Scan(&effectsCount); err != nil {
			t.Fatalf("count effects: %v", err)
		}
		if effectsCount != 1 {
			t.Errorf("effect rows after redelivery = %d, want 1", effectsCount)
		}
		var processedCount int
		if err := db.QueryRowContext(context.Background(), rebindQuery(dialect, "SELECT COUNT(*) FROM "+prefix+"processed WHERE consumer = ? AND key = ?"), consumer, key).Scan(&processedCount); err != nil {
			t.Fatalf("count processed keys: %v", err)
		}
		if processedCount != 1 {
			t.Errorf("processed keys = %d, want 1", processedCount)
		}
		counts, err := queue.Counts(context.Background(), queueName)
		if err != nil {
			t.Fatalf("Counts: %v", err)
		}
		if counts != (sqlqueue.Counts{}) {
			t.Errorf("Counts after the second Ack = %+v, want zero", counts)
		}
	})
}
