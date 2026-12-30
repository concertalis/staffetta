package sqlqueue

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"slices"

	"github.com/concertalis/staffetta"
)

func buildSchema(dialect Dialect, prefix string) []string {
	integer := "INTEGER"
	blob := "BLOB"
	if dialect == PostgreSQL {
		integer = "BIGINT"
		blob = "BYTEA"
	}
	messages := prefix + "messages"
	claimIndex := prefix + "messages_claim"
	leaseIndex := prefix + "messages_lease"
	processed := prefix + "processed"
	processedIndex := prefix + "processed_time"
	schema := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  queue TEXT NOT NULL,
  id TEXT NOT NULL,
  name TEXT NOT NULL,
  version %s NOT NULL,
  correlation_id TEXT NOT NULL,
  causation_id TEXT NOT NULL,
  content_type TEXT NOT NULL,
  created_at_us %s NOT NULL,
  attempt %s NOT NULL,
  visible_at_us %s NOT NULL,
  lease_token TEXT NOT NULL,
  dead_reason TEXT NOT NULL,
  dead_at_us %s NOT NULL,
  headers %s NOT NULL,
  trace_context %s NOT NULL,
  payload %s NOT NULL,
  PRIMARY KEY (queue, id)
)`, messages, integer, integer, integer, integer, integer, blob, blob, blob),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (queue, visible_at_us) WHERE dead_at_us = 0`, claimIndex, messages),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (lease_token)`, leaseIndex, messages),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  consumer TEXT NOT NULL,
  key TEXT NOT NULL,
  processed_at_us %s NOT NULL,
  PRIMARY KEY (consumer, key)
)`, processed, integer),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (processed_at_us)`, processedIndex, processed),
	}
	if dialect == SQLite {
		schema = append(schema, fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (queue) WHERE %s",
			prefix+"messages_bad_ts", messages, damagedVisibility))
	}
	return schema
}

func (q *Queue) messagesTable() string {
	return q.prefix + "messages"
}

func (q *Queue) processedTable() string {
	return q.prefix + "processed"
}

// Schema returns the DDL statements for the application's own migrations. The
// returned slice is a copy.
func (q *Queue) Schema() []string {
	if q == nil {
		return nil
	}
	return slices.Clone(q.schema)
}

// CreateSchema creates the tables and indexes. It is safe to run many times
// and from several processes at once.
func (q *Queue) CreateSchema(ctx context.Context) error {
	if err := q.checkCall(ctx); err != nil {
		return err
	}
	conn, err := q.db.Conn(ctx)
	if err != nil {
		if q.isClosed() {
			return staffetta.ErrClosed
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("sqlqueue: create schema: %w", err)
	}
	defer func() { _ = conn.Close() }()
	if q.dialect == SQLite {
		return q.createSchemaSQLite(ctx, conn)
	}
	return q.createSchemaPostgres(ctx, conn)
}

func (q *Queue) createSchemaSQLite(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		discardConn(conn)
		if q.isClosed() {
			return staffetta.ErrClosed
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("sqlqueue: create schema: %w", err)
	}
	if err := q.runSchema(ctx, conn); err != nil {
		rollbackConn(ctx, conn)
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		rollbackConn(ctx, conn)
		return fmt.Errorf("sqlqueue: create schema: %w", err)
	}
	return nil
}

func (q *Queue) createSchemaPostgres(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx, "BEGIN"); err != nil {
		discardConn(conn)
		if q.isClosed() {
			return staffetta.ErrClosed
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("sqlqueue: create schema: %w", err)
	}
	if _, err := conn.ExecContext(ctx, q.bind("SELECT pg_advisory_xact_lock(?)"), advisoryLockKey); err != nil {
		rollbackConn(ctx, conn)
		return fmt.Errorf("sqlqueue: lock schema creation: %w", err)
	}
	if err := q.runSchema(ctx, conn); err != nil {
		rollbackConn(ctx, conn)
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		rollbackConn(ctx, conn)
		return fmt.Errorf("sqlqueue: create schema: %w", err)
	}
	return nil
}

func (q *Queue) runSchema(ctx context.Context, conn *sql.Conn) error {
	for _, statement := range q.schema {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("sqlqueue: create schema: %w", err)
		}
	}
	return nil
}

// discardConn removes a connection from the pool and closes it, which rolls
// back any transaction still open on it.
func discardConn(conn *sql.Conn) {
	if conn == nil {
		return
	}
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

// rollbackConn rolls back with a fresh time limit that ignores any cancellation
// or deadline on ctx. A failed rollback discards the connection so it never
// returns to the pool with an open transaction.
func rollbackConn(ctx context.Context, conn *sql.Conn) {
	if conn == nil {
		return
	}
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), claimTimeout)
	defer cancel()
	if _, err := conn.ExecContext(rollbackCtx, "ROLLBACK"); err != nil {
		discardConn(conn)
	}
}
