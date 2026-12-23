package sqltest_test

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/concertalis/persistence"
	"github.com/concertalis/persistence/sqlite"
	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/sqlqueue"
)

func Example_sendInTransaction() {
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
}

func Example_firstTime() {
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
}
