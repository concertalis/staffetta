package sqltest

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/concertalis/persistence"
	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/sqlqueue"
	"github.com/concertalis/staffetta/worker"
)

func TestPostgresSerializableFirstTimeCommitsEffectOnce(t *testing.T) {
	db := RequirePostgres(t)
	queue, prefix := newQueue(t, db, sqlqueue.PostgreSQL)
	ctx := t.Context()
	effects := prefix + "effects"
	if _, err := db.ExecContext(ctx, "CREATE TABLE "+effects+" (key TEXT PRIMARY KEY)"); err != nil {
		t.Fatalf("create effects: %v", err)
	}
	runner, err := persistence.NewRunner(db, persistenceDialect(sqlqueue.PostgreSQL))
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	const key = "user:alice"
	for _, wantFirst := range []bool{true, false} {
		first, err := runner.RunValue(ctx, sql.TxOptions{Isolation: sql.LevelSerializable}, func(txCtx context.Context, tx *persistence.Tx) (bool, error) {
			first, err := queue.FirstTime(txCtx, tx, "welcome-email", key)
			if err != nil || !first {
				return false, err
			}
			if _, err := tx.ExecContext(txCtx, "INSERT INTO "+effects+" (key) VALUES ($1)", key); err != nil {
				return false, err
			}
			return true, nil
		})
		if err != nil || first != wantFirst {
			t.Fatalf("serializable handler = %v, %v; want %v, nil", first, err, wantFirst)
		}
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+effects+" WHERE key = $1", key).Scan(&count); err != nil || count != 1 {
		t.Errorf("committed effects for %q = %d, %v; want 1", key, count, err)
	}
}

// TestWorkerRetriesFirstTimeSerializationConflict shows that a serializable
// FirstTime conflict can be handled by returning the error: the worker retries,
// and the next attempt gets false.
func TestWorkerRetriesFirstTimeSerializationConflict(t *testing.T) {
	db := RequirePostgres(t)
	queue, prefix := newQueue(t, db, sqlqueue.PostgreSQL)
	runner, runnerErr := persistence.NewRunner(db, persistenceDialect(sqlqueue.PostgreSQL))
	if runnerErr != nil {
		t.Fatalf("NewRunner: %v", runnerErr)
	}
	key := uuid.New().String()
	consumer := "serializable-handler"

	holding, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		t.Fatalf("begin holding transaction: %v", err)
	}
	holdingOpen := true
	defer func() {
		if holdingOpen {
			_ = holding.Rollback()
		}
	}()
	var count int
	if queryErr := holding.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM "+prefix+"processed").Scan(&count); queryErr != nil {
		t.Fatalf("snapshot query: %v", queryErr)
	}
	heldFirst, err := queue.FirstTime(context.Background(), holding, consumer, key)
	if err != nil || !heldFirst {
		t.Fatalf("holding FirstTime = %v, %v; want true, nil", heldFirst, err)
	}

	attempts := make(chan int, 2)
	firsts := make(chan bool, 2)
	handlerErrors := make(chan error, 2)
	snapshotReady := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseNow := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseNow()

	builder := staffetta.NewBuilder()
	builder.Register(createUserContract, func(ctx context.Context, _ createUser) (struct{}, error) {
		info, _ := staffetta.MessageInfoFrom(ctx)
		attempts <- info.Attempt
		if info.Attempt == 1 {
			_, runErr := runner.RunValue(ctx, sql.TxOptions{Isolation: sql.LevelSerializable}, func(txCtx context.Context, tx *persistence.Tx) (bool, error) {
				var rows int
				if queryErr := tx.QueryRowContext(txCtx, "SELECT COUNT(*) FROM "+prefix+"processed").Scan(&rows); queryErr != nil {
					return false, queryErr
				}
				snapshotReady <- struct{}{}
				select {
				case <-release:
				case <-txCtx.Done():
					return false, txCtx.Err()
				}
				return queue.FirstTime(txCtx, tx, consumer, key)
			})
			handlerErrors <- runErr
			if runErr != nil {
				return struct{}{}, runErr
			}
			return struct{}{}, nil
		}
		first, runErr := runner.RunValue(ctx, sql.TxOptions{Isolation: sql.LevelSerializable}, func(txCtx context.Context, tx *persistence.Tx) (bool, error) {
			return queue.FirstTime(txCtx, tx, consumer, key)
		})
		if runErr != nil {
			handlerErrors <- runErr
			return struct{}{}, runErr
		}
		firsts <- first
		return struct{}{}, nil
	})
	bus, buildErr := builder.Build()
	if buildErr != nil {
		t.Fatalf("Build: %v", buildErr)
	}
	sender, senderErr := staffetta.NewSender(queue, staffetta.DefaultEnvelopeOptions())
	if senderErr != nil {
		t.Fatalf("NewSender: %v", senderErr)
	}
	if _, sendErr := sender.Send(context.Background(), createUserContract, createUser{Name: "Alice"}, staffetta.SendOptions{}); sendErr != nil {
		t.Fatalf("Send: %v", sendErr)
	}
	runWorker, newErr := worker.New("serializableworker", bus, queue, worker.Options{
		Queues:    []string{queueName},
		Lease:     2 * time.Second,
		RetryBase: 20 * time.Millisecond,
		RetryMax:  40 * time.Millisecond,
	})
	if newErr != nil {
		t.Fatalf("worker.New: %v", newErr)
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	workerDone := make(chan error, 1)
	go func() { workerDone <- runWorker.Run(runCtx) }()
	stopped := false
	defer func() {
		if stopped {
			return
		}
		releaseNow()
		cancelRun()
		select {
		case doneErr := <-workerDone:
			_ = doneErr
		case <-time.After(2 * time.Second):
		}
	}()

	select {
	case attempt := <-attempts:
		if attempt != 1 {
			t.Errorf("first handler attempt = %d, want 1", attempt)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the first handler attempt")
	}
	select {
	case <-snapshotReady:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the handler snapshot")
	}
	if commitErr := holding.Commit(); commitErr != nil {
		t.Fatalf("commit holding transaction: %v", commitErr)
	}
	holdingOpen = false
	releaseNow()
	select {
	case conflictErr := <-handlerErrors:
		if conflictErr == nil {
			t.Fatal("first handler attempt succeeded, want a serialization conflict")
		}
		if !persistenceDialect(sqlqueue.PostgreSQL).IsConflict(conflictErr) {
			t.Fatalf("first handler error = %v, want a conflict", conflictErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the conflict")
	}
	select {
	case attempt := <-attempts:
		if attempt != 2 {
			t.Errorf("second handler attempt = %d, want 2", attempt)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the retry")
	}
	select {
	case first := <-firsts:
		if first {
			t.Error("retried FirstTime = true, want false")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the retried FirstTime")
	}
	cancelRun()
	select {
	case doneErr := <-workerDone:
		stopped = true
		if doneErr != nil {
			t.Errorf("worker.Run: %v", doneErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the worker to stop")
	}
	select {
	case extraErr := <-handlerErrors:
		t.Errorf("unexpected extra handler error: %v", extraErr)
	default:
	}
	var processedCount int
	if countErr := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM "+prefix+"processed WHERE consumer = $1 AND key = $2", consumer, key).Scan(&processedCount); countErr != nil {
		t.Fatalf("count processed keys: %v", countErr)
	}
	if processedCount != 1 {
		t.Errorf("processed keys = %d, want 1", processedCount)
	}
	counts, err := queue.Counts(context.Background(), queueName)
	if err != nil {
		t.Fatalf("Counts: %v", err)
	}
	if counts != (sqlqueue.Counts{}) {
		t.Errorf("Counts at end = %+v, want zero", counts)
	}
}
