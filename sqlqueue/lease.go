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
	err := q.db.QueryRowContext(ctx, q.bind(query), microseconds(d), lease.Token).Scan(&expiresAtUS)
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
	result, err := q.db.ExecContext(ctx, q.bind(query), lease.Token)
	if err != nil {
		return fmt.Errorf("sqlqueue: ack: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sqlqueue: ack: %w", err)
	}
	if affected == 0 {
		return staffetta.ErrLeaseLost
	}
	return nil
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
	result, err := q.db.ExecContext(ctx, q.bind(query), microseconds(delay), lease.Token)
	if err != nil {
		return fmt.Errorf("sqlqueue: retry: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sqlqueue: retry: %w", err)
	}
	if affected == 0 {
		return staffetta.ErrLeaseLost
	}
	return nil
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
	result, err := q.db.ExecContext(ctx, q.bind(query), string(reason), lease.Token)
	if err != nil {
		return fmt.Errorf("sqlqueue: dead letter: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sqlqueue: dead letter: %w", err)
	}
	if affected == 0 {
		return staffetta.ErrLeaseLost
	}
	return nil
}
