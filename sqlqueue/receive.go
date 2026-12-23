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

const messageColumns = "queue, id, name, version, correlation_id, causation_id, content_type, created_at_us, attempt, visible_at_us, lease_token, dead_reason, dead_at_us, headers, trace_context, payload"

type rowScanner interface {
	Scan(dest ...any) error
}

type rawMessage struct {
	queue         string
	id            string
	name          string
	correlationID string
	causationID   string
	contentType   string
	leaseToken    string
	deadReason    string
	headers       []byte
	traceContext  []byte
	payload       []byte
	createdAtUS   int64
	visibleAtUS   int64
	deadAtUS      int64
	version       int
	attempt       int
}

var errDamagedMessage = errors.New("sqlqueue: stored message is damaged")

func scanMessage(scanner rowScanner) (rawMessage, error) {
	var message rawMessage
	err := scanner.Scan(
		&message.queue,
		&message.id,
		&message.name,
		&message.version,
		&message.correlationID,
		&message.causationID,
		&message.contentType,
		&message.createdAtUS,
		&message.attempt,
		&message.visibleAtUS,
		&message.leaseToken,
		&message.deadReason,
		&message.deadAtUS,
		&message.headers,
		&message.traceContext,
		&message.payload,
	)
	return message, err
}

func decodeEnvelope(message rawMessage, attempt int) (staffetta.Envelope, error) {
	id, err := uuid.Parse(message.id)
	if err != nil {
		return staffetta.Envelope{}, errDamagedMessage
	}
	correlationID, err := uuid.Parse(message.correlationID)
	if err != nil {
		return staffetta.Envelope{}, errDamagedMessage
	}
	causationID, err := uuid.Parse(message.causationID)
	if err != nil {
		return staffetta.Envelope{}, errDamagedMessage
	}
	var headers map[string]string
	if err := json.Unmarshal(message.headers, &headers); err != nil {
		return staffetta.Envelope{}, errDamagedMessage
	}
	var traceContext map[string]string
	if err := json.Unmarshal(message.traceContext, &traceContext); err != nil {
		return staffetta.Envelope{}, errDamagedMessage
	}
	envelope := staffetta.Envelope{
		ID:            id,
		Name:          message.name,
		Version:       message.version,
		CorrelationID: correlationID,
		CausationID:   causationID,
		CreatedAt:     time.UnixMicro(message.createdAtUS).UTC(),
		Attempt:       attempt,
		ContentType:   message.contentType,
		Headers:       headers,
		TraceContext:  traceContext,
		Payload:       message.payload,
	}
	if err := envelope.Validate(); err != nil {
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
		delivery, claimed, err := q.claim(ctx, callCtx, queue, lease)
		if err != nil {
			return staffetta.Delivery{}, err
		}
		if claimed {
			return delivery, nil
		}
		if waitErr := q.wait(callCtx, ctx); waitErr != nil {
			return staffetta.Delivery{}, waitErr
		}
	}
}

func (q *Queue) hasReady(callCtx, callerCtx context.Context, queue string) (bool, error) {
	query := fmt.Sprintf(
		"SELECT 1 FROM %s WHERE queue = ? AND dead_at_us = 0 AND visible_at_us <= %s LIMIT 1",
		q.messagesTable(), q.nowExpr(),
	)
	var one int
	err := q.db.QueryRowContext(callCtx, q.bind(query), queue).Scan(&one)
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

func (q *Queue) claim(callerCtx, callCtx context.Context, queue string, lease time.Duration) (staffetta.Delivery, bool, error) {
	if q.dialect == SQLite {
		return q.claimSQLite(callerCtx, callCtx, queue, lease)
	}
	return q.claimPostgres(callerCtx, callCtx, queue, lease)
}

func (q *Queue) claimSQLite(callerCtx, callCtx context.Context, queue string, lease time.Duration) (staffetta.Delivery, bool, error) {
	conn, err := q.acquireClaimConn(callCtx, callerCtx)
	if err != nil {
		return staffetta.Delivery{}, false, err
	}
	defer func() { _ = conn.Close() }()
	if q.isClosed() {
		return staffetta.Delivery{}, false, staffetta.ErrClosed
	}
	if _, beginErr := conn.ExecContext(callCtx, "BEGIN IMMEDIATE"); beginErr != nil {
		discardConn(conn)
		if q.isClosed() {
			return staffetta.Delivery{}, false, staffetta.ErrClosed
		}
		if ctxErr := callerCtx.Err(); ctxErr != nil {
			return staffetta.Delivery{}, false, ctxErr
		}
		if ctxErr := callCtx.Err(); ctxErr != nil {
			return staffetta.Delivery{}, false, ctxErr
		}
		return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: begin claim: %w", beginErr)
	}
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(callCtx), claimTimeout)
	defer cancel()
	delivery, claimed, err := q.claimSQLiteTx(claimCtx, conn, queue, lease)
	if err != nil {
		rollbackConn(claimCtx, conn)
		return staffetta.Delivery{}, false, err
	}
	if !claimed {
		rollbackConn(claimCtx, conn)
		return staffetta.Delivery{}, false, nil
	}
	if _, err := conn.ExecContext(claimCtx, "COMMIT"); err != nil {
		rollbackConn(claimCtx, conn)
		return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: commit claim: %w", err)
	}
	return delivery, true, nil
}

func (q *Queue) claimSQLiteTx(ctx context.Context, conn *sql.Conn, queue string, lease time.Duration) (staffetta.Delivery, bool, error) {
	for {
		selectQuery := fmt.Sprintf(
			"SELECT %s FROM %s WHERE queue = ? AND dead_at_us = 0 AND visible_at_us <= %s ORDER BY visible_at_us, id LIMIT 1",
			messageColumns, q.messagesTable(), q.nowExpr(),
		)
		message, err := scanMessage(conn.QueryRowContext(ctx, q.bind(selectQuery), queue))
		if errors.Is(err, sql.ErrNoRows) {
			return staffetta.Delivery{}, false, nil
		}
		if err != nil {
			return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: claim message: %w", err)
		}
		nextAttempt := message.attempt + 1
		envelope, decodeErr := decodeEnvelope(message, nextAttempt)
		if decodeErr != nil {
			if markErr := q.markDamaged(ctx, conn, queue, message.id); markErr != nil {
				return staffetta.Delivery{}, false, markErr
			}
			continue
		}
		token := uuid.New().String()
		updateQuery := fmt.Sprintf(
			"UPDATE %s SET lease_token = ?, attempt = ?, visible_at_us = %s + ? WHERE queue = ? AND id = ? AND dead_at_us = 0",
			q.messagesTable(), q.nowExpr(),
		)
		result, err := conn.ExecContext(ctx, q.bind(updateQuery), token, nextAttempt, microseconds(lease), queue, message.id)
		if err != nil {
			return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: claim message: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: claim message: %w", err)
		}
		if affected != 1 {
			return staffetta.Delivery{}, false, errors.New("sqlqueue: claim message: row was not updated")
		}
		return staffetta.Delivery{
			Queue:    queue,
			Lease:    staffetta.Lease{Token: token},
			Envelope: envelope,
		}, true, nil
	}
}

func (q *Queue) claimPostgres(callerCtx, callCtx context.Context, queue string, lease time.Duration) (staffetta.Delivery, bool, error) {
	conn, err := q.acquireClaimConn(callCtx, callerCtx)
	if err != nil {
		return staffetta.Delivery{}, false, err
	}
	defer func() { _ = conn.Close() }()
	if q.isClosed() {
		return staffetta.Delivery{}, false, staffetta.ErrClosed
	}
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(callCtx), claimTimeout)
	defer cancel()
	if _, beginErr := conn.ExecContext(claimCtx, "BEGIN"); beginErr != nil {
		discardConn(conn)
		return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: begin claim: %w", beginErr)
	}
	delivery, claimed, err := q.claimPostgresTx(claimCtx, conn, queue, lease)
	if err != nil {
		rollbackConn(claimCtx, conn)
		return staffetta.Delivery{}, false, err
	}
	if !claimed {
		rollbackConn(claimCtx, conn)
		return staffetta.Delivery{}, false, nil
	}
	if _, err := conn.ExecContext(claimCtx, "COMMIT"); err != nil {
		rollbackConn(claimCtx, conn)
		return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: commit claim: %w", err)
	}
	return delivery, true, nil
}

func (q *Queue) claimPostgresTx(ctx context.Context, conn *sql.Conn, queue string, lease time.Duration) (staffetta.Delivery, bool, error) {
	for {
		selectQuery := fmt.Sprintf(
			"SELECT %s FROM %s WHERE queue = ? AND dead_at_us = 0 AND visible_at_us <= %s ORDER BY visible_at_us, id LIMIT 1 FOR UPDATE SKIP LOCKED",
			messageColumns, q.messagesTable(), q.nowExpr(),
		)
		message, err := scanMessage(conn.QueryRowContext(ctx, q.bind(selectQuery), queue))
		if errors.Is(err, sql.ErrNoRows) {
			return staffetta.Delivery{}, false, nil
		}
		if err != nil {
			return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: claim message: %w", err)
		}
		nextAttempt := message.attempt + 1
		envelope, decodeErr := decodeEnvelope(message, nextAttempt)
		if decodeErr != nil {
			if markErr := q.markDamaged(ctx, conn, queue, message.id); markErr != nil {
				return staffetta.Delivery{}, false, markErr
			}
			continue
		}
		token := uuid.New().String()
		updateQuery := fmt.Sprintf(
			"UPDATE %s SET lease_token = ?, attempt = ?, visible_at_us = %s + ? WHERE queue = ? AND id = ? AND dead_at_us = 0",
			q.messagesTable(), q.nowExpr(),
		)
		result, err := conn.ExecContext(ctx, q.bind(updateQuery), token, nextAttempt, microseconds(lease), queue, message.id)
		if err != nil {
			return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: claim message: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return staffetta.Delivery{}, false, fmt.Errorf("sqlqueue: claim message: %w", err)
		}
		if affected != 1 {
			return staffetta.Delivery{}, false, errors.New("sqlqueue: claim message: row was not updated")
		}
		return staffetta.Delivery{
			Queue:    queue,
			Lease:    staffetta.Lease{Token: token},
			Envelope: envelope,
		}, true, nil
	}
}

func (q *Queue) markDamaged(ctx context.Context, execer Querier, queue, id string) error {
	query := fmt.Sprintf(
		"UPDATE %s SET dead_at_us = %s, dead_reason = ?, lease_token = '' WHERE queue = ? AND id = ? AND dead_at_us = 0",
		q.messagesTable(), q.nowExpr(),
	)
	if _, err := execer.ExecContext(ctx, q.bind(query), string(staffetta.ReasonInvalidEnvelope), queue, id); err != nil {
		return fmt.Errorf("sqlqueue: dead-letter damaged message: %w", err)
	}
	return nil
}
