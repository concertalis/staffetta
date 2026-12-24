package sqlqueue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// FirstTime records key for consumer inside tx. It returns true when this
// transaction inserted the key, and false when a committed transaction
// already recorded it. Call it in the same transaction as the handler's own
// changes so a rollback removes the key too. A *sql.DB is refused: it would
// keep the key when the handler fails, and the retry would skip the work.
func (q *Queue) FirstTime(ctx context.Context, tx Querier, consumer, key string) (bool, error) {
	if err := q.checkCall(ctx); err != nil {
		return false, err
	}
	if isNilValue(tx) {
		return false, errors.New("sqlqueue: nil transaction")
	}
	if _, pool := tx.(*sql.DB); pool {
		return false, errors.New("sqlqueue: FirstTime needs the handler's transaction, not a *sql.DB")
	}
	if consumer == "" || key == "" {
		return false, errors.New("sqlqueue: consumer and key are required")
	}
	if !validText(consumer) || !validText(key) {
		return false, errors.New("sqlqueue: consumer and key must be UTF-8 without a zero byte")
	}
	query := fmt.Sprintf(
		"INSERT INTO %s (consumer, key, processed_at_us) VALUES (?, ?, %s) ON CONFLICT (consumer, key) DO NOTHING",
		q.processedTable(), q.nowExpr(),
	)
	result, err := tx.ExecContext(ctx, q.bind(query), consumer, key)
	if err != nil {
		return false, fmt.Errorf("sqlqueue: record processed key: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("sqlqueue: record processed key: %w", err)
	}
	return affected == 1, nil
}

// ForgetProcessed deletes processed keys recorded before before and returns
// how many were deleted. It is never called automatically. Deleting a key
// whose message can still be retried or replayed lets that message run again.
func (q *Queue) ForgetProcessed(ctx context.Context, before time.Time) (int64, error) {
	if err := q.checkCall(ctx); err != nil {
		return 0, err
	}
	query := fmt.Sprintf("DELETE FROM %s WHERE processed_at_us < ?", q.processedTable())
	result, err := q.db.ExecContext(ctx, q.bind(query), before.UTC().UnixMicro())
	if err != nil {
		return 0, fmt.Errorf("sqlqueue: forget processed keys: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("sqlqueue: forget processed keys: %w", err)
	}
	return affected, nil
}
