package sqlqueue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/concertalis/staffetta"
)

// Extend pushes a live lease's expiry out by d and returns the new expiry from
// the database clock.
func (q *Queue) Extend(ctx context.Context, lease staffetta.Lease, d time.Duration) (time.Time, error) {
	if err := q.checkCall(ctx); err != nil {
		return time.Time{}, err
	}
	if d <= 0 {
		return time.Time{}, errors.New("sqlqueue: lease extension must be positive")
	}
	if lease.Token == "" {
		return time.Time{}, staffetta.ErrLeaseLost
	}
	query := fmt.Sprintf(
		"UPDATE %s SET visible_at_us = %s + ? WHERE lease_token = ? AND dead_at_us = 0 AND visible_at_us > %s RETURNING visible_at_us",
		q.messagesTable(), q.nowExpr(), q.nowExpr(),
	)
	var expiresAtUS int64
	err := q.single(ctx, func(db Querier) error {
		return db.QueryRowContext(ctx, q.bind(query), microseconds(d), lease.Token).Scan(&expiresAtUS)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, staffetta.ErrLeaseLost
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("sqlqueue: extend lease: %w", err)
	}
	return time.UnixMicro(expiresAtUS).UTC(), nil
}

// Ack removes a message that a live lease holds.
func (q *Queue) Ack(ctx context.Context, lease staffetta.Lease) error {
	if err := q.checkCall(ctx); err != nil {
		return err
	}
	if lease.Token == "" {
		return staffetta.ErrLeaseLost
	}
	query := fmt.Sprintf(
		"DELETE FROM %s WHERE lease_token = ? AND dead_at_us = 0 AND visible_at_us > %s",
		q.messagesTable(), q.nowExpr(),
	)
	return q.changeLease(ctx, "ack", query, lease.Token)
}

// Retry releases a live lease so the message is delivered again after delay.
func (q *Queue) Retry(ctx context.Context, lease staffetta.Lease, delay time.Duration) error {
	if err := q.checkCall(ctx); err != nil {
		return err
	}
	if delay < 0 {
		return errors.New("sqlqueue: delay must not be negative")
	}
	if lease.Token == "" {
		return staffetta.ErrLeaseLost
	}
	query := fmt.Sprintf(
		"UPDATE %s SET lease_token = '', visible_at_us = %s + ? WHERE lease_token = ? AND dead_at_us = 0 AND visible_at_us > %s",
		q.messagesTable(), q.nowExpr(), q.nowExpr(),
	)
	return q.changeLease(ctx, "retry", query, microseconds(delay), lease.Token)
}

// DeadLetter moves a live lease's message to the dead letters with a fixed
// reason.
func (q *Queue) DeadLetter(ctx context.Context, lease staffetta.Lease, reason staffetta.Reason) error {
	if err := q.checkCall(ctx); err != nil {
		return err
	}
	if !validReason(reason) {
		return errors.New("sqlqueue: invalid dead-letter reason")
	}
	if lease.Token == "" {
		return staffetta.ErrLeaseLost
	}
	query := fmt.Sprintf(
		"UPDATE %s SET lease_token = '', dead_at_us = %s, dead_reason = ? WHERE lease_token = ? AND dead_at_us = 0 AND visible_at_us > %s",
		q.messagesTable(), q.nowExpr(), q.nowExpr(),
	)
	return q.changeLease(ctx, "dead letter", query, string(reason), lease.Token)
}

// changeLease runs a statement that matches a live lease. No matching row
// means the lease is lost.
func (q *Queue) changeLease(ctx context.Context, action, query string, args ...any) error {
	var affected int64
	err := q.single(ctx, func(db Querier) error {
		result, err := db.ExecContext(ctx, q.bind(query), args...)
		if err != nil {
			return err
		}
		affected, err = result.RowsAffected()
		return err
	})
	if err != nil {
		return fmt.Errorf("sqlqueue: %s: %w", action, err)
	}
	if affected == 0 {
		return staffetta.ErrLeaseLost
	}
	return nil
}

// single runs one writing statement that is its own transaction. Never use it
// for an application's transaction. A stricter default
// isolation level in PostgreSQL can refuse it with a serialization failure,
// which changes nothing. It then runs again at READ COMMITTED, where a single
// statement cannot fail that way.
func (q *Queue) single(ctx context.Context, statement func(Querier) error) error {
	if q.dialect == SQLite {
		release, err := q.writeSlot(ctx)
		if err != nil {
			return err
		}
		defer release()
	}
	return q.statement(ctx, statement)
}

// writeSlot lets one write of this queue at a time wait for SQLite's write
// lock. SQLite does not serve waiting writers in order, so many of them can
// keep one waiting past its busy timeout.
func (q *Queue) writeSlot(ctx context.Context) (release func(), err error) {
	select {
	case q.writing <- struct{}{}:
		return func() { <-q.writing }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (q *Queue) statement(ctx context.Context, statement func(Querier) error) error {
	err := statement(q.db)
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || state.SQLState() != "40001" {
		return err
	}
	tx, err := q.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	if err := statement(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}
