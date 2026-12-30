package sqlqueue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
)

const messageColumns = "id, name, version, correlation_id, causation_id, content_type, created_at_us, attempt, headers, trace_context, payload"

const damagedVisibility = "dead_at_us = 0 AND typeof(visible_at_us) <> 'integer'"

type rowScanner interface {
	Scan(dest ...any) error
}

// rawMessage holds a stored row exactly as the driver returned it. SQLite
// stores a value of any type in any column, so scanning into fixed Go types
// would turn one damaged row into an error on every Receive.
type rawMessage struct {
	id            any
	name          any
	version       any
	correlationID any
	causationID   any
	contentType   any
	createdAtUS   any
	attempt       any
	headers       any
	traceContext  any
	payload       any
}

var errDamagedMessage = errors.New("sqlqueue: stored message is damaged")

func scanMessage(scanner rowScanner) (rawMessage, error) {
	var message rawMessage
	err := scanner.Scan(
		&message.id,
		&message.name,
		&message.version,
		&message.correlationID,
		&message.causationID,
		&message.contentType,
		&message.createdAtUS,
		&message.attempt,
		&message.headers,
		&message.traceContext,
		&message.payload,
	)
	return message, err
}

// columnReader converts stored values and remembers whether one had the wrong
// type.
type columnReader struct {
	damaged bool
}

func (r *columnReader) text(value any) string {
	return string(r.bytes(value))
}

func (r *columnReader) bytes(value any) []byte {
	switch stored := value.(type) {
	case string:
		return []byte(stored)
	case []byte:
		return stored
	default:
		r.damaged = true
		return nil
	}
}

func (r *columnReader) integer(value any) int64 {
	stored, ok := value.(int64)
	if !ok {
		r.damaged = true
	}
	return stored
}

func (r *columnReader) id(value any) uuid.UUID {
	id, err := uuid.Parse(r.text(value))
	if err != nil {
		r.damaged = true
	}
	return id
}

func (r *columnReader) stringMap(value any) map[string]string {
	var values map[string]string
	if err := json.Unmarshal(r.bytes(value), &values); err != nil {
		r.damaged = true
	}
	return values
}

// decodeEnvelope rebuilds the envelope of the delivery that is being claimed,
// so its attempt is one more than the stored one.
func decodeEnvelope(message rawMessage) (staffetta.Envelope, error) {
	var read columnReader
	attempt := read.integer(message.attempt)
	envelope := staffetta.Envelope{
		ID:            read.id(message.id),
		Name:          read.text(message.name),
		Version:       int(read.integer(message.version)),
		CorrelationID: read.id(message.correlationID),
		CausationID:   read.id(message.causationID),
		CreatedAt:     time.UnixMicro(read.integer(message.createdAtUS)).UTC(),
		Attempt:       int(attempt) + 1,
		ContentType:   read.text(message.contentType),
		Headers:       read.stringMap(message.headers),
		TraceContext:  read.stringMap(message.traceContext),
		Payload:       read.bytes(message.payload),
	}
	if read.damaged || attempt < 0 || envelope.Validate() != nil {
		return staffetta.Envelope{}, errDamagedMessage
	}
	return envelope, nil
}

// Receive waits for one ready message and leases it. A cancelled Receive
// never loses a message: once the claim transaction has begun it runs to
// completion under its own short limit, and a successful claim returns its
// delivery even if the caller's context has just ended.
func (q *Queue) Receive(ctx context.Context, queue string, lease time.Duration) (staffetta.Delivery, error) {
	if err := q.checkCall(ctx); err != nil {
		return staffetta.Delivery{}, err
	}
	if lease <= 0 {
		return staffetta.Delivery{}, errors.New("sqlqueue: lease must be positive")
	}
	callCtx, cancelCall := mergeCancel(ctx, q.closeCtx)
	defer cancelCall()
	for {
		if err := q.checkCall(ctx); err != nil {
			return staffetta.Delivery{}, err
		}
		ready, err := q.hasReady(callCtx, ctx, queue)
		if err != nil {
			return staffetta.Delivery{}, err
		}
		if !ready {
			if waitErr := q.wait(callCtx, ctx); waitErr != nil {
				return staffetta.Delivery{}, waitErr
			}
			continue
		}
		delivery, outcome, err := q.claim(ctx, callCtx, queue, lease)
		if err != nil {
			return staffetta.Delivery{}, err
		}
		if outcome == claimDelivered {
			return delivery, nil
		}
		if outcome == claimDamaged {
			continue // The damaged row is out of the way; look again at once.
		}
		if waitErr := q.wait(callCtx, ctx); waitErr != nil {
			return staffetta.Delivery{}, waitErr
		}
	}
}

func (q *Queue) hasReady(callCtx, callerCtx context.Context, queue string) (bool, error) {
	query := fmt.Sprintf(
		"SELECT 1 FROM %s WHERE queue = ? AND dead_at_us = 0 AND visible_at_us <= %s",
		q.messagesTable(), q.nowExpr(),
	)
	args := []any{queue}
	if q.dialect == SQLite {
		// Keep the ready time range and the damage check on separate indexes.
		query += fmt.Sprintf(" UNION ALL SELECT 1 FROM %s WHERE queue = ? AND %s", q.messagesTable(), damagedVisibility)
		args = append(args, queue)
	}
	query += " LIMIT 1"
	var one int
	err := q.statement(callCtx, func(db Querier) error {
		return db.QueryRowContext(callCtx, q.bind(query), args...).Scan(&one)
	})
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	default:
		if q.isClosed() {
			return false, staffetta.ErrClosed
		}
		if ctxErr := callerCtx.Err(); ctxErr != nil {
			return false, ctxErr
		}
		if ctxErr := callCtx.Err(); ctxErr != nil {
			return false, ctxErr
		}
		return false, fmt.Errorf("sqlqueue: check ready message: %w", err)
	}
}

func (q *Queue) wait(callCtx, callerCtx context.Context) error {
	timer := time.NewTimer(q.poll)
	defer stopTimer(timer)
	select {
	case <-callCtx.Done():
		if q.isClosed() {
			return staffetta.ErrClosed
		}
		if ctxErr := callerCtx.Err(); ctxErr != nil {
			return ctxErr
		}
		return callCtx.Err()
	case <-timer.C:
		return nil
	}
}

func stopTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func (q *Queue) acquireClaimConn(callCtx, callerCtx context.Context) (*sql.Conn, error) {
	conn, err := q.db.Conn(callCtx)
	if err != nil {
		if q.isClosed() {
			return nil, staffetta.ErrClosed
		}
		if ctxErr := callerCtx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if ctxErr := callCtx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("sqlqueue: acquire claim connection: %w", err)
	}
	return conn, nil
}

// claimOutcome says what one claim transaction did.
type claimOutcome int

const (
	claimNothing claimOutcome = iota
	claimDelivered
	claimDamaged
)

// claim runs one claim transaction. It handles one row, and commits both a
// delivery and the move of a damaged row to the dead letters.
func (q *Queue) claim(callerCtx, callCtx context.Context, queue string, lease time.Duration) (staffetta.Delivery, claimOutcome, error) {
	if q.dialect == SQLite {
		release, slotErr := q.writeSlot(callCtx)
		if slotErr != nil {
			if q.isClosed() {
				return staffetta.Delivery{}, claimNothing, staffetta.ErrClosed
			}
			return staffetta.Delivery{}, claimNothing, slotErr
		}
		defer release()
	}
	conn, err := q.acquireClaimConn(callCtx, callerCtx)
	if err != nil {
		return staffetta.Delivery{}, claimNothing, err
	}
	defer func() { _ = conn.Close() }()
	if q.isClosed() {
		return staffetta.Delivery{}, claimNothing, staffetta.ErrClosed
	}
	if beginErr := q.beginClaim(callCtx, conn); beginErr != nil {
		discardConn(conn)
		if q.isClosed() {
			return staffetta.Delivery{}, claimNothing, staffetta.ErrClosed
		}
		if ctxErr := callerCtx.Err(); ctxErr != nil {
			return staffetta.Delivery{}, claimNothing, ctxErr
		}
		if q.dialect == SQLite && isBusy(beginErr) {
			return staffetta.Delivery{}, claimNothing, nil // Another writer; ask again until the context ends.
		}
		return staffetta.Delivery{}, claimNothing, fmt.Errorf("sqlqueue: begin claim: %w", beginErr)
	}
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(callCtx), claimTimeout)
	defer cancel()
	delivery, outcome, err := q.claimRow(claimCtx, conn, queue, lease)
	if err != nil || outcome == claimNothing {
		rollbackConn(claimCtx, conn)
		return staffetta.Delivery{}, claimNothing, err
	}
	if _, err := conn.ExecContext(claimCtx, "COMMIT"); err != nil {
		rollbackConn(claimCtx, conn)
		return staffetta.Delivery{}, claimNothing, fmt.Errorf("sqlqueue: commit claim: %w", err)
	}
	return delivery, outcome, nil
}

// isBusy reports SQLite's "database is locked": the write lock stayed taken
// for the whole busy timeout, and the statement did nothing. The extended
// result codes keep the primary code in the low byte.
func isBusy(err error) bool {
	const sqliteBusy = 5
	var coded interface{ Code() int }
	return errors.As(err, &coded) && coded.Code()&0xff == sqliteBusy
}

// beginClaim starts the claim transaction. SQLite waits for the write lock
// with the caller's context. PostgreSQL names its isolation level, because
// SKIP LOCKED returns conflict errors under a stricter database default.
func (q *Queue) beginClaim(callCtx context.Context, conn *sql.Conn) error {
	if q.dialect == SQLite {
		_, err := conn.ExecContext(callCtx, "BEGIN IMMEDIATE")
		return err
	}
	beginCtx, cancel := context.WithTimeout(context.WithoutCancel(callCtx), claimTimeout)
	defer cancel()
	_, err := conn.ExecContext(beginCtx, "BEGIN ISOLATION LEVEL READ COMMITTED")
	return err
}

func (q *Queue) claimRow(ctx context.Context, conn *sql.Conn, queue string, lease time.Duration) (staffetta.Delivery, claimOutcome, error) {
	if q.dialect == SQLite {
		// Malformed timestamps may never sort into the ready range.
		// #nosec G201 -- The table name uses a validated prefix and the predicate is constant.
		query := fmt.Sprintf("SELECT id FROM %s WHERE queue = ? AND %s LIMIT 1", q.messagesTable(), damagedVisibility)
		var id any
		err := conn.QueryRowContext(ctx, query, queue).Scan(&id)
		switch {
		case err == nil:
			return q.quarantine(ctx, conn, queue, id)
		case !errors.Is(err, sql.ErrNoRows):
			return staffetta.Delivery{}, claimNothing, fmt.Errorf("sqlqueue: find damaged visibility: %w", err)
		}
	}
	selectQuery := fmt.Sprintf(
		"SELECT %s FROM %s WHERE queue = ? AND dead_at_us = 0 AND visible_at_us <= %s ORDER BY visible_at_us, id LIMIT 1",
		messageColumns, q.messagesTable(), q.nowExpr(),
	)
	if q.dialect == PostgreSQL {
		selectQuery += " FOR UPDATE SKIP LOCKED"
	}
	message, err := scanMessage(conn.QueryRowContext(ctx, q.bind(selectQuery), queue))
	if errors.Is(err, sql.ErrNoRows) {
		return staffetta.Delivery{}, claimNothing, nil
	}
	if err != nil {
		return staffetta.Delivery{}, claimNothing, fmt.Errorf("sqlqueue: claim message: %w", err)
	}
	// Both updates name the row by its stored ID, which need not be readable.
	envelope, err := decodeEnvelope(message)
	if err != nil {
		return q.quarantine(ctx, conn, queue, message.id)
	}
	token := uuid.New().String()
	query := fmt.Sprintf(
		"UPDATE %s SET lease_token = ?, attempt = ?, visible_at_us = %s + ? WHERE queue = ? AND id = ? AND dead_at_us = 0",
		q.messagesTable(), q.nowExpr(),
	)
	if err := updateOneRow(ctx, conn, q.bind(query), token, envelope.Attempt, microseconds(lease), queue, message.id); err != nil {
		return staffetta.Delivery{}, claimNothing, fmt.Errorf("sqlqueue: claim message: %w", err)
	}
	return staffetta.Delivery{
		Queue:    queue,
		Lease:    staffetta.Lease{Token: token},
		Envelope: envelope,
	}, claimDelivered, nil
}

func (q *Queue) quarantine(ctx context.Context, conn *sql.Conn, queue string, id any) (staffetta.Delivery, claimOutcome, error) {
	query := fmt.Sprintf(
		"UPDATE %s SET dead_at_us = %s, dead_reason = ?, lease_token = '' WHERE queue = ? AND id = ? AND dead_at_us = 0",
		q.messagesTable(), q.nowExpr(),
	)
	if err := updateOneRow(ctx, conn, q.bind(query), string(staffetta.ReasonInvalidEnvelope), queue, id); err != nil {
		return staffetta.Delivery{}, claimNothing, fmt.Errorf("sqlqueue: dead-letter damaged message: %w", err)
	}
	return staffetta.Delivery{}, claimDamaged, nil
}

// updateOneRow fails unless the statement changed exactly one row. A claim
// that changed nothing would otherwise find the same row again, forever.
func updateOneRow(ctx context.Context, conn *sql.Conn, query string, args ...any) error {
	result, err := conn.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return errors.New("row was not updated")
	}
	return nil
}
