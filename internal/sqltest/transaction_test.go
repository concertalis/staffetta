package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/concertalis/persistence"
	"github.com/concertalis/persistence/postgres"
	"github.com/concertalis/persistence/sqlite"
	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/sqlqueue"
	"github.com/concertalis/staffetta/worker"
)

type createUser struct {
	Name string
}

var createUserContract = staffetta.Command[createUser, struct{}]("users.create", 1).OnQueue(queueName)

func persistenceDialect(dialect sqlqueue.Dialect) persistence.Dialect {
	if dialect == sqlqueue.SQLite {
		return sqlite.Dialect()
	}
	return postgres.Dialect()
}

func newFixedSender(t *testing.T, publisher staffetta.Publisher, ids ...uuid.UUID) *staffetta.Sender {
	t.Helper()
	options := staffetta.DefaultEnvelopeOptions()
	next := 0
	options.NewID = func() uuid.UUID {
		if next < len(ids) {
			id := ids[next]
			next++
			return id
		}
		return uuid.New()
	}
	sender, err := staffetta.NewSender(publisher, options)
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	return sender
}

func expectNoMessage(t *testing.T, queue *sqlqueue.Queue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	delivery, err := queue.Receive(ctx, queueName, time.Second)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Receive with nothing ready = id %s attempt %d, error %v; want DeadlineExceeded", delivery.Envelope.ID, delivery.Envelope.Attempt, err)
	}
}

func waitForIdle(db *sql.DB) {
	deadline := time.Now().Add(time.Second)
	for db.Stats().InUse != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSendInsideSQLTransactionCommitAndVisibility(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		id := uuid.New()
		tx, err := db.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		sender := newFixedSender(t, queue.In(tx), id)
		receipt, err := sender.Send(context.Background(), createUserContract, createUser{Name: "Alice"}, staffetta.SendOptions{})
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("Send: %v", err)
		}
		if receipt.ID != id {
			_ = tx.Rollback()
			t.Fatalf("receipt ID = %s, want %s", receipt.ID, id)
		}
		expectNoMessage(t, queue)
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		delivery := mustReceive(t, queue, 2*time.Second)
		if delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 {
			t.Errorf("delivery = id %s attempt %d, want %s attempt 1", delivery.Envelope.ID, delivery.Envelope.Attempt, id)
		}
		mustAck(t, queue, delivery.Lease)
	})
}

func TestSendInsidePersistenceTransactionCommitAndVisibility(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		runner, err := persistence.NewRunner(db, persistenceDialect(dialect))
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}
		id := uuid.New()
		if err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
			sender := newFixedSender(t, queue.In(tx), id)
			if _, sendErr := sender.Send(ctx, createUserContract, createUser{Name: "Alice"}, staffetta.SendOptions{}); sendErr != nil {
				return sendErr
			}
			receiveCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
			defer cancel()
			if _, receiveErr := queue.Receive(receiveCtx, queueName, time.Second); !errors.Is(receiveErr, context.DeadlineExceeded) {
				return errors.New("message was visible before the transaction committed")
			}
			return nil
		}); err != nil {
			t.Fatalf("Run: %v", err)
		}
		delivery := mustReceive(t, queue, 2*time.Second)
		if delivery.Envelope.ID != id || delivery.Envelope.Attempt != 1 {
			t.Errorf("delivery = id %s attempt %d, want %s attempt 1", delivery.Envelope.ID, delivery.Envelope.Attempt, id)
		}
		mustAck(t, queue, delivery.Lease)
	})
}

func TestSendInsideTransactionRollback(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		runner, err := persistence.NewRunner(db, persistenceDialect(dialect))
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}

		t.Run("sql.Tx", func(t *testing.T) {
			tx, beginErr := db.BeginTx(context.Background(), nil)
			if beginErr != nil {
				t.Fatalf("BeginTx: %v", beginErr)
			}
			sender := newFixedSender(t, queue.In(tx), uuid.New())
			if _, sendErr := sender.Send(context.Background(), createUserContract, createUser{Name: "Alice"}, staffetta.SendOptions{}); sendErr != nil {
				_ = tx.Rollback()
				t.Fatalf("Send: %v", sendErr)
			}
			if rollbackErr := tx.Rollback(); rollbackErr != nil {
				t.Fatalf("Rollback: %v", rollbackErr)
			}
			expectNoMessage(t, queue)
		})

		t.Run("persistence.Tx", func(t *testing.T) {
			rollback := errors.New("rollback the outbox too")
			runErr := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
				sender := newFixedSender(t, queue.In(tx), uuid.New())
				if _, sendErr := sender.Send(ctx, createUserContract, createUser{Name: "Alice"}, staffetta.SendOptions{}); sendErr != nil {
					return sendErr
				}
				return rollback
			})
			if !errors.Is(runErr, rollback) {
				t.Fatalf("Run = %v, want the rollback error", runErr)
			}
			expectNoMessage(t, queue)
		})
	})
}

func TestSendInsideTransactionPanicRollsBack(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		runner, err := persistence.NewRunner(db, persistenceDialect(dialect))
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}

		t.Run("sql.Tx", func(t *testing.T) {
			recovered := func() (value any) {
				tx, beginErr := db.BeginTx(context.Background(), nil)
				if beginErr != nil {
					t.Fatalf("BeginTx: %v", beginErr)
				}
				defer func() {
					value = recover()
					_ = tx.Rollback()
				}()
				sender := newFixedSender(t, queue.In(tx), uuid.New())
				if _, sendErr := sender.Send(context.Background(), createUserContract, createUser{Name: "Panic"}, staffetta.SendOptions{}); sendErr != nil {
					t.Fatalf("Send: %v", sendErr)
				}
				panic("boom")
			}()
			if recovered != "boom" {
				t.Fatalf("recovered = %v, want boom", recovered)
			}
			expectNoMessage(t, queue)
		})

		t.Run("persistence.Tx", func(t *testing.T) {
			var recovered any
			func() {
				defer func() { recovered = recover() }()
				_ = runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
					sender := newFixedSender(t, queue.In(tx), uuid.New())
					if _, sendErr := sender.Send(ctx, createUserContract, createUser{Name: "Panic"}, staffetta.SendOptions{}); sendErr != nil {
						return sendErr
					}
					panic("boom")
				})
			}()
			if recovered != "boom" {
				t.Fatalf("recovered = %v, want boom", recovered)
			}
			expectNoMessage(t, queue)
		})
	})
}

func TestSendInsideSavepointRolledBack(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		runner, err := persistence.NewRunner(db, persistenceDialect(dialect))
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}

		t.Run("sql.Tx", func(t *testing.T) {
			discardedID := uuid.New()
			keptID := uuid.New()
			tx, beginErr := db.BeginTx(context.Background(), nil)
			if beginErr != nil {
				t.Fatalf("BeginTx: %v", beginErr)
			}
			if _, execErr := tx.ExecContext(context.Background(), "SAVEPOINT outbox_sp"); execErr != nil {
				_ = tx.Rollback()
				t.Fatalf("SAVEPOINT: %v", execErr)
			}
			sender := newFixedSender(t, queue.In(tx), discardedID)
			if _, sendErr := sender.Send(context.Background(), createUserContract, createUser{Name: "Discarded"}, staffetta.SendOptions{}); sendErr != nil {
				_ = tx.Rollback()
				t.Fatalf("Send inside savepoint: %v", sendErr)
			}
			if _, execErr := tx.ExecContext(context.Background(), "ROLLBACK TO SAVEPOINT outbox_sp"); execErr != nil {
				_ = tx.Rollback()
				t.Fatalf("ROLLBACK TO SAVEPOINT: %v", execErr)
			}
			if _, execErr := tx.ExecContext(context.Background(), "RELEASE SAVEPOINT outbox_sp"); execErr != nil {
				_ = tx.Rollback()
				t.Fatalf("RELEASE SAVEPOINT: %v", execErr)
			}
			keptSender := newFixedSender(t, queue.In(tx), keptID)
			if _, sendErr := keptSender.Send(context.Background(), createUserContract, createUser{Name: "Kept"}, staffetta.SendOptions{}); sendErr != nil {
				_ = tx.Rollback()
				t.Fatalf("Send after savepoint: %v", sendErr)
			}
			if commitErr := tx.Commit(); commitErr != nil {
				t.Fatalf("Commit: %v", commitErr)
			}
			delivery := mustReceive(t, queue, 2*time.Second)
			if delivery.Envelope.ID != keptID {
				t.Errorf("delivery = %s, want kept message %s", delivery.Envelope.ID, keptID)
			}
			mustAck(t, queue, delivery.Lease)
			expectNoMessage(t, queue)
		})

		t.Run("persistence.Tx", func(t *testing.T) {
			discardedID := uuid.New()
			keptID := uuid.New()
			discard := errors.New("discard savepoint")
			runErr := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
				spErr := tx.Savepoint(ctx, func(spCtx context.Context, child *persistence.Tx) error {
					sender := newFixedSender(t, queue.In(child), discardedID)
					if _, sendErr := sender.Send(spCtx, createUserContract, createUser{Name: "Discarded"}, staffetta.SendOptions{}); sendErr != nil {
						return sendErr
					}
					return discard
				})
				if !errors.Is(spErr, discard) {
					return spErr
				}
				sender := newFixedSender(t, queue.In(tx), keptID)
				_, sendErr := sender.Send(ctx, createUserContract, createUser{Name: "Kept"}, staffetta.SendOptions{})
				return sendErr
			})
			if runErr != nil {
				t.Fatalf("Run: %v", runErr)
			}
			delivery := mustReceive(t, queue, 2*time.Second)
			if delivery.Envelope.ID != keptID {
				t.Errorf("delivery = %s, want kept message %s", delivery.Envelope.ID, keptID)
			}
			mustAck(t, queue, delivery.Lease)
			expectNoMessage(t, queue)
		})
	})
}

func TestSendWithCancelledContext(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		runner, err := persistence.NewRunner(db, persistenceDialect(dialect))
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}

		t.Run("sql.Tx refuses cancelled send and stays usable", func(t *testing.T) {
			rejectedID := uuid.New()
			acceptedID := uuid.New()
			tx, beginErr := db.BeginTx(context.Background(), nil)
			if beginErr != nil {
				t.Fatalf("BeginTx: %v", beginErr)
			}
			canceledCtx, cancel := context.WithCancel(context.Background())
			cancel()
			rejectedSender := newFixedSender(t, queue.In(tx), rejectedID)
			if _, sendErr := rejectedSender.Send(canceledCtx, createUserContract, createUser{Name: "Rejected"}, staffetta.SendOptions{}); !errors.Is(sendErr, context.Canceled) {
				_ = tx.Rollback()
				t.Fatalf("Send with cancelled context = %v, want context.Canceled", sendErr)
			}
			acceptedSender := newFixedSender(t, queue.In(tx), acceptedID)
			if _, sendErr := acceptedSender.Send(context.Background(), createUserContract, createUser{Name: "Accepted"}, staffetta.SendOptions{}); sendErr != nil {
				_ = tx.Rollback()
				t.Fatalf("Send after refused message: %v", sendErr)
			}
			if commitErr := tx.Commit(); commitErr != nil {
				t.Fatalf("Commit: %v", commitErr)
			}
			delivery := mustReceive(t, queue, 2*time.Second)
			if delivery.Envelope.ID != acceptedID {
				t.Errorf("delivery = %s, want %s", delivery.Envelope.ID, acceptedID)
			}
			mustAck(t, queue, delivery.Lease)
			expectNoMessage(t, queue)
		})

		t.Run("persistence.Tx refuses cancelled send and stays usable", func(t *testing.T) {
			rejectedID := uuid.New()
			acceptedID := uuid.New()
			runErr := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
				canceledCtx, cancel := context.WithCancel(ctx)
				cancel()
				rejectedSender := newFixedSender(t, queue.In(tx), rejectedID)
				if _, sendErr := rejectedSender.Send(canceledCtx, createUserContract, createUser{Name: "Rejected"}, staffetta.SendOptions{}); !errors.Is(sendErr, context.Canceled) {
					return sendErr
				}
				acceptedSender := newFixedSender(t, queue.In(tx), acceptedID)
				_, sendErr := acceptedSender.Send(ctx, createUserContract, createUser{Name: "Accepted"}, staffetta.SendOptions{})
				return sendErr
			})
			if runErr != nil {
				t.Fatalf("Run: %v", runErr)
			}
			delivery := mustReceive(t, queue, 2*time.Second)
			if delivery.Envelope.ID != acceptedID {
				t.Errorf("delivery = %s, want %s", delivery.Envelope.ID, acceptedID)
			}
			mustAck(t, queue, delivery.Lease)
			expectNoMessage(t, queue)
		})

		t.Run("sql.Tx cancelled before commit", func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			tx, beginErr := db.BeginTx(ctx, nil)
			if beginErr != nil {
				cancel()
				t.Fatalf("BeginTx: %v", beginErr)
			}
			sender := newFixedSender(t, queue.In(tx), uuid.New())
			if _, sendErr := sender.Send(context.Background(), createUserContract, createUser{Name: "Cancelled"}, staffetta.SendOptions{}); sendErr != nil {
				cancel()
				_ = tx.Rollback()
				t.Fatalf("Send: %v", sendErr)
			}
			cancel()
			if commitErr := tx.Commit(); commitErr == nil {
				t.Fatal("Commit after cancellation returned nil")
			}
			_ = tx.Rollback()
			waitForIdle(db)
			expectNoMessage(t, queue)
		})

		t.Run("persistence.Tx cancelled before commit", func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			runErr := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
				sender := newFixedSender(t, queue.In(tx), uuid.New())
				if _, sendErr := sender.Send(callbackCtx, createUserContract, createUser{Name: "Cancelled"}, staffetta.SendOptions{}); sendErr != nil {
					return sendErr
				}
				cancel()
				return nil
			})
			if !errors.Is(runErr, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", runErr)
			}
			waitForIdle(db)
			expectNoMessage(t, queue)
		})
	})
}

func TestSendDuplicateInsideTransaction(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		runner, err := persistence.NewRunner(db, persistenceDialect(dialect))
		if err != nil {
			t.Fatalf("NewRunner: %v", err)
		}

		t.Run("sql.Tx", func(t *testing.T) {
			firstID := uuid.New()
			secondID := uuid.New()
			tx, beginErr := db.BeginTx(context.Background(), nil)
			if beginErr != nil {
				t.Fatalf("BeginTx: %v", beginErr)
			}
			firstSender := newFixedSender(t, queue.In(tx), firstID, firstID)
			if _, sendErr := firstSender.Send(context.Background(), createUserContract, createUser{Name: "First"}, staffetta.SendOptions{}); sendErr != nil {
				_ = tx.Rollback()
				t.Fatalf("first Send: %v", sendErr)
			}
			if _, dupErr := firstSender.Send(context.Background(), createUserContract, createUser{Name: "Again"}, staffetta.SendOptions{}); !errors.Is(dupErr, staffetta.ErrDuplicateMessage) {
				_ = tx.Rollback()
				t.Fatalf("duplicate Send = %v, want ErrDuplicateMessage", dupErr)
			}
			secondSender := newFixedSender(t, queue.In(tx), secondID)
			if _, sendErr := secondSender.Send(context.Background(), createUserContract, createUser{Name: "Second"}, staffetta.SendOptions{}); sendErr != nil {
				_ = tx.Rollback()
				t.Fatalf("Send after duplicate: %v", sendErr)
			}
			if commitErr := tx.Commit(); commitErr != nil {
				t.Fatalf("Commit after duplicate: %v", commitErr)
			}
			seen := make(map[uuid.UUID]struct{}, 2)
			for range 2 {
				delivery := mustReceive(t, queue, 2*time.Second)
				if delivery.Envelope.Attempt != 1 {
					t.Errorf("message %s attempt = %d, want 1", delivery.Envelope.ID, delivery.Envelope.Attempt)
				}
				if _, duplicate := seen[delivery.Envelope.ID]; duplicate {
					t.Errorf("message %s delivered twice", delivery.Envelope.ID)
				}
				seen[delivery.Envelope.ID] = struct{}{}
				mustAck(t, queue, delivery.Lease)
			}
			if _, ok := seen[firstID]; !ok {
				t.Errorf("first message %s was not delivered", firstID)
			}
			if _, ok := seen[secondID]; !ok {
				t.Errorf("second message %s was not delivered", secondID)
			}
			expectNoMessage(t, queue)
		})

		t.Run("persistence.Tx", func(t *testing.T) {
			firstID := uuid.New()
			secondID := uuid.New()
			runErr := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
				firstSender := newFixedSender(t, queue.In(tx), firstID, firstID)
				if _, sendErr := firstSender.Send(ctx, createUserContract, createUser{Name: "First"}, staffetta.SendOptions{}); sendErr != nil {
					return sendErr
				}
				if _, dupErr := firstSender.Send(ctx, createUserContract, createUser{Name: "Again"}, staffetta.SendOptions{}); !errors.Is(dupErr, staffetta.ErrDuplicateMessage) {
					if dupErr == nil {
						return errors.New("duplicate Send returned nil error")
					}
					return dupErr
				}
				secondSender := newFixedSender(t, queue.In(tx), secondID)
				_, sendErr := secondSender.Send(ctx, createUserContract, createUser{Name: "Second"}, staffetta.SendOptions{})
				return sendErr
			})
			if runErr != nil {
				t.Fatalf("Run: %v", runErr)
			}
			seen := make(map[uuid.UUID]struct{}, 2)
			for range 2 {
				delivery := mustReceive(t, queue, 2*time.Second)
				seen[delivery.Envelope.ID] = struct{}{}
				mustAck(t, queue, delivery.Lease)
			}
			if _, ok := seen[firstID]; !ok {
				t.Errorf("first message %s was not delivered", firstID)
			}
			if _, ok := seen[secondID]; !ok {
				t.Errorf("second message %s was not delivered", secondID)
			}
			if len(seen) != 2 {
				t.Errorf("delivered %d unique messages, want 2", len(seen))
			}
			expectNoMessage(t, queue)
		})
	})
}

func TestInNilAndFinishedTransaction(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, _ := newQueue(t, db, dialect)
		envelope := testEnvelope(uuid.New(), "{}")
		if err := queue.In(nil).Publish(context.Background(), queueName, envelope, 0); err == nil {
			t.Error("In(nil).Publish returned nil error")
		}
		tx, beginErr := db.BeginTx(context.Background(), nil)
		if beginErr != nil {
			t.Fatalf("BeginTx: %v", beginErr)
		}
		if commitErr := tx.Commit(); commitErr != nil {
			t.Fatalf("Commit: %v", commitErr)
		}
		if err := queue.In(tx).Publish(context.Background(), queueName, testEnvelope(uuid.New(), "{}"), 0); err == nil {
			t.Error("sending through a finished transaction returned nil error")
		}
		another, secondBeginErr := db.BeginTx(context.Background(), nil)
		if secondBeginErr != nil {
			t.Fatalf("second BeginTx: %v", secondBeginErr)
		}
		if rollbackErr := another.Rollback(); rollbackErr != nil {
			t.Fatalf("Rollback: %v", rollbackErr)
		}
		if err := queue.In(another).Publish(context.Background(), queueName, testEnvelope(uuid.New(), "{}"), 0); err == nil {
			t.Error("sending through a rolled back transaction returned nil error")
		}
		expectNoMessage(t, queue)
	})
}

func TestOutboxWithApplicationRowAndWorker(t *testing.T) {
	forEachDialect(t, func(t *testing.T, db *sql.DB, dialect sqlqueue.Dialect) {
		queue, prefix := newQueue(t, db, dialect)
		usersTable := prefix + "users"
		runner, runnerErr := persistence.NewRunner(db, persistenceDialect(dialect))
		if runnerErr != nil {
			t.Fatalf("NewRunner: %v", runnerErr)
		}
		if _, err := db.ExecContext(context.Background(), `CREATE TABLE `+usersTable+` (
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL,
  handled INTEGER NOT NULL DEFAULT 0
)`); err != nil {
			t.Fatalf("create users table: %v", err)
		}

		if err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
			if _, execErr := tx.ExecContext(ctx, rebindQuery(dialect, "INSERT INTO "+usersTable+" (id, name) VALUES (?, ?)"), 1, "Alice"); execErr != nil {
				return execErr
			}
			sender, senderErr := staffetta.NewSender(queue.In(tx), staffetta.DefaultEnvelopeOptions())
			if senderErr != nil {
				return senderErr
			}
			_, sendErr := sender.Send(ctx, createUserContract, createUser{Name: "Alice"}, staffetta.SendOptions{})
			return sendErr
		}); err != nil {
			t.Fatalf("save user and send: %v", err)
		}
		var handled int
		if err := db.QueryRowContext(context.Background(), rebindQuery(dialect, "SELECT handled FROM "+usersTable+" WHERE id = ?"), 1).Scan(&handled); err != nil {
			t.Fatalf("read user row: %v", err)
		}
		if handled != 0 {
			t.Errorf("handled = %d before the worker ran, want 0", handled)
		}

		handledNames := make(chan string, 2)
		builder := staffetta.NewBuilder()
		builder.Register(createUserContract, func(ctx context.Context, message createUser) (struct{}, error) {
			if _, execErr := db.ExecContext(ctx, rebindQuery(dialect, "UPDATE "+usersTable+" SET handled = 1 WHERE name = ?"), message.Name); execErr != nil {
				return struct{}{}, execErr
			}
			handledNames <- message.Name
			return struct{}{}, nil
		})
		bus, err := builder.Build()
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		runWorker, err := worker.New("users", bus, queue, worker.Options{Queues: []string{queueName}})
		if err != nil {
			t.Fatalf("worker.New: %v", err)
		}
		runCtx, cancelRun := context.WithCancel(context.Background())
		workerDone := make(chan error, 1)
		go func() { workerDone <- runWorker.Run(runCtx) }()
		select {
		case name := <-handledNames:
			if name != "Alice" {
				t.Errorf("handled name = %q, want Alice", name)
			}
		case workerErr := <-workerDone:
			cancelRun()
			t.Fatalf("worker stopped before handling the message: %v", workerErr)
		case <-time.After(5 * time.Second):
			cancelRun()
			t.Fatalf("timed out waiting for the worker: %v", <-workerDone)
		}
		cancelRun()
		if doneErr := <-workerDone; doneErr != nil {
			t.Errorf("worker.Run: %v", doneErr)
		}
		if queryErr := db.QueryRowContext(context.Background(), rebindQuery(dialect, "SELECT handled FROM "+usersTable+" WHERE id = ?"), 1).Scan(&handled); queryErr != nil {
			t.Fatalf("read handled user row: %v", queryErr)
		}
		if handled != 1 {
			t.Errorf("handled = %d after the worker ran, want 1", handled)
		}
		counts, err := queue.Counts(context.Background(), queueName)
		if err != nil {
			t.Fatalf("Counts: %v", err)
		}
		if counts != (sqlqueue.Counts{}) {
			t.Errorf("Counts after the worker acknowledged = %+v, want zero", counts)
		}

		rollback := errors.New("discard the user and its message")
		runErr := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
			if _, execErr := tx.ExecContext(ctx, rebindQuery(dialect, "INSERT INTO "+usersTable+" (id, name) VALUES (?, ?)"), 2, "Bob"); execErr != nil {
				return execErr
			}
			sender, senderErr := staffetta.NewSender(queue.In(tx), staffetta.DefaultEnvelopeOptions())
			if senderErr != nil {
				return senderErr
			}
			if _, sendErr := sender.Send(ctx, createUserContract, createUser{Name: "Bob"}, staffetta.SendOptions{}); sendErr != nil {
				return sendErr
			}
			return rollback
		})
		if !errors.Is(runErr, rollback) {
			t.Fatalf("rolled back Run = %v, want rollback error", runErr)
		}
		var count int
		if err := db.QueryRowContext(context.Background(), rebindQuery(dialect, "SELECT COUNT(*) FROM "+usersTable+" WHERE id = ?"), 2).Scan(&count); err != nil {
			t.Fatalf("count rolled back user: %v", err)
		}
		if count != 0 {
			t.Errorf("rolled back user rows = %d, want 0", count)
		}
		expectNoMessage(t, queue)
	})
}
