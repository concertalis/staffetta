package sqlqueue

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
)

// Counts returns the number of messages on a queue by state, using the
// database's clock.
func (q *Queue) Counts(ctx context.Context, queue string) (Counts, error) {
	if err := q.checkCall(ctx); err != nil {
		return Counts{}, err
	}
	now := q.nowExpr()
	query := fmt.Sprintf(
		`SELECT
  COALESCE(SUM(CASE WHEN dead_at_us = 0 AND visible_at_us <= %s THEN 1 ELSE 0 END), 0),
  COALESCE(SUM(CASE WHEN dead_at_us = 0 AND visible_at_us > %s AND lease_token <> '' THEN 1 ELSE 0 END), 0),
  COALESCE(SUM(CASE WHEN dead_at_us = 0 AND visible_at_us > %s AND lease_token = '' THEN 1 ELSE 0 END), 0),
  COALESCE(SUM(CASE WHEN dead_at_us <> 0 THEN 1 ELSE 0 END), 0)
FROM %s WHERE queue = ?`,
		now, now, now, q.messagesTable(),
	)
	var waiting, leased, delayed, dead int64
	if err := q.db.QueryRowContext(ctx, q.bind(query), queue).Scan(&waiting, &leased, &delayed, &dead); err != nil {
		return Counts{}, fmt.Errorf("sqlqueue: count messages: %w", err)
	}
	return Counts{
		Waiting: int(waiting),
		Leased:  int(leased),
		Delayed: int(delayed),
		Dead:    int(dead),
	}, nil
}

// DeadLetters lists dead letters for a queue, earliest dead-letter time first
// then ID. It never returns payloads or headers. limit must be positive.
//
// A damaged row whose ID is not a UUID cannot be named, so it is left out and
// does not use up the limit; Counts still includes it. Another damaged value
// is listed as zero or empty.
func (q *Queue) DeadLetters(ctx context.Context, queue string, limit int) ([]DeadLetter, error) {
	if err := q.checkCall(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, errors.New("sqlqueue: dead letter limit must be positive")
	}
	letters := make([]DeadLetter, 0)
	var last *deadLetterRow
	for {
		page, err := q.deadLetterPage(ctx, queue, last, max(limit, minDeadLetterPage))
		if err != nil {
			return nil, fmt.Errorf("sqlqueue: list dead letters: %w", err)
		}
		for _, row := range page {
			letter, ok := row.letter()
			if !ok {
				continue
			}
			letters = append(letters, letter)
			if len(letters) == limit {
				return letters, nil
			}
		}
		if len(page) < max(limit, minDeadLetterPage) {
			return letters, nil
		}
		last = &page[len(page)-1]
	}
}

// minDeadLetterPage keeps a small limit from reading many unreadable rows one
// query at a time.
const minDeadLetterPage = 100

// deadLetterRow holds the stored values, which SQLite does not check.
type deadLetterRow struct {
	id       any
	name     any
	version  any
	attempt  any
	reason   any
	deadAtUS any
}

func (r deadLetterRow) letter() (DeadLetter, bool) {
	var identity, rest columnReader
	id := identity.id(r.id)
	reason := staffetta.Reason(identity.text(r.reason))
	if identity.damaged || !validReason(reason) {
		return DeadLetter{}, false
	}
	return DeadLetter{
		ID:      id,
		Name:    rest.text(r.name),
		Version: int(rest.integer(r.version)),
		Attempt: int(rest.integer(r.attempt)),
		Reason:  reason,
		Time:    time.UnixMicro(rest.integer(r.deadAtUS)).UTC(),
	}, true
}

// deadLetterPage reads up to size dead letters that follow last.
func (q *Queue) deadLetterPage(ctx context.Context, queue string, last *deadLetterRow, size int) ([]deadLetterRow, error) {
	query := fmt.Sprintf("SELECT id, name, version, attempt, dead_reason, dead_at_us FROM %s WHERE queue = ? AND dead_at_us <> 0", q.messagesTable())
	args := []any{queue}
	if last != nil {
		query += " AND (dead_at_us, id) > (?, ?)"
		args = append(args, last.deadAtUS, last.id)
	}
	query += " ORDER BY dead_at_us, id LIMIT ?"
	args = append(args, size)
	rows, err := q.db.QueryContext(ctx, q.bind(query), args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var page []deadLetterRow
	for rows.Next() {
		var row deadLetterRow
		if err := rows.Scan(&row.id, &row.name, &row.version, &row.attempt, &row.reason, &row.deadAtUS); err != nil {
			return nil, err
		}
		page = append(page, row)
	}
	return page, rows.Err()
}

// ReplayDeadLetters puts the explicitly named dead letters back on a queue.
// It refuses an empty list or a duplicate ID, changes nothing when any named
// ID is not a dead letter on that queue, resets attempts to 0 and keeps each
// ID.
func (q *Queue) ReplayDeadLetters(ctx context.Context, queue string, ids []uuid.UUID) error {
	if err := q.checkCall(ctx); err != nil {
		return err
	}
	if len(ids) == 0 {
		return errors.New("sqlqueue: replay needs explicit message IDs")
	}
	seen := make(map[uuid.UUID]struct{}, len(ids))
	for _, id := range ids {
		if _, duplicate := seen[id]; duplicate {
			return errors.New("sqlqueue: duplicate message ID for replay")
		}
		seen[id] = struct{}{}
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlqueue: replay dead letters: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	placeholders := strings.TrimSuffix(strings.Repeat("?, ", len(ids)), ", ")
	query := fmt.Sprintf(
		"UPDATE %s SET visible_at_us = %s, attempt = 0, lease_token = '', dead_at_us = 0, dead_reason = '' WHERE queue = ? AND dead_at_us <> 0 AND id IN (%s)",
		q.messagesTable(), q.nowExpr(), placeholders,
	)
	args := make([]any, 0, len(ids)+1)
	args = append(args, queue)
	for _, id := range ids {
		args = append(args, id.String())
	}
	result, err := tx.ExecContext(ctx, q.bind(query), args...)
	if err != nil {
		return fmt.Errorf("sqlqueue: replay dead letters: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sqlqueue: replay dead letters: %w", err)
	}
	if affected != int64(len(ids)) {
		return errors.New("sqlqueue: dead letter not found")
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlqueue: replay dead letters: %w", err)
	}
	committed = true
	return nil
}
