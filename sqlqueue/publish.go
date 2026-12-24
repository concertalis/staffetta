package sqlqueue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/concertalis/staffetta"
)

// Publish stores a copy of the envelope for later delivery. It validates the
// queue, envelope, payload size and delay before any SQL. A repeated ID on the
// same queue returns staffetta.ErrDuplicateMessage and leaves the first
// message unchanged.
func (q *Queue) Publish(ctx context.Context, queue string, e staffetta.Envelope, delay time.Duration) error {
	if err := q.checkCall(ctx); err != nil {
		return err
	}
	if err := q.validatePublish(queue, e, delay); err != nil {
		return err
	}
	return q.single(ctx, func(db Querier) error {
		return q.insertMessage(ctx, db, queue, e, delay)
	})
}

func (q *Queue) validatePublish(queue string, e staffetta.Envelope, delay time.Duration) error {
	if queue == "" {
		return errors.New("sqlqueue: queue name is empty")
	}
	if delay < 0 {
		return errors.New("sqlqueue: delay must not be negative")
	}
	if err := e.Validate(); err != nil {
		return err
	}
	if !validText(queue) {
		return errors.New("sqlqueue: queue name must be UTF-8 without a zero byte")
	}
	if !validText(e.ContentType) {
		return errors.New("sqlqueue: content type must be UTF-8 without a zero byte")
	}
	if !validMap(e.Headers) {
		return errors.New("sqlqueue: headers must be UTF-8")
	}
	if !validMap(e.TraceContext) {
		return errors.New("sqlqueue: trace context must be UTF-8")
	}
	if len(e.Payload) > q.maxPayload {
		return fmt.Errorf("sqlqueue: payload is %d bytes; limit is %d bytes", len(e.Payload), q.maxPayload)
	}
	return nil
}

// validText reports whether PostgreSQL can store value as text. It refuses a
// zero byte and invalid UTF-8, and the failed statement would end the
// application's transaction.
func validText(value string) bool {
	return utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}

// validMap reports whether JSON can store values unchanged. It would silently
// replace invalid UTF-8, and it escapes a zero byte.
func validMap(values map[string]string) bool {
	for key, value := range values {
		if !utf8.ValidString(key) || !utf8.ValidString(value) {
			return false
		}
	}
	return true
}

// In returns a Publisher that sends inside tx. A nil tx, a finished
// transaction and a closed queue return an error and never panic.
func (q *Queue) In(tx Querier) staffetta.Publisher {
	return &transactionPublisher{queue: q, tx: tx}
}

type transactionPublisher struct {
	queue *Queue
	tx    Querier
}

var _ staffetta.Publisher = (*transactionPublisher)(nil)

// Capabilities reports the queue's capabilities.
func (p *transactionPublisher) Capabilities() staffetta.Capabilities {
	if p == nil || p.queue == nil {
		return staffetta.Capabilities{}
	}
	return p.queue.Capabilities()
}

// Publish inserts the message through the transaction.
func (p *transactionPublisher) Publish(ctx context.Context, queue string, e staffetta.Envelope, delay time.Duration) error {
	if p == nil || p.queue == nil {
		return staffetta.ErrClosed
	}
	if err := p.queue.checkCall(ctx); err != nil {
		return err
	}
	if isNilValue(p.tx) {
		return errors.New("sqlqueue: nil transaction")
	}
	if err := p.queue.validatePublish(queue, e, delay); err != nil {
		return err
	}
	return p.queue.insertMessage(ctx, p.tx, queue, e, delay)
}

func (q *Queue) insertMessage(ctx context.Context, execer Querier, queue string, e staffetta.Envelope, delay time.Duration) error {
	headers, err := json.Marshal(e.Headers)
	if err != nil {
		return errors.New("sqlqueue: could not encode headers")
	}
	traceContext, err := json.Marshal(e.TraceContext)
	if err != nil {
		return errors.New("sqlqueue: could not encode trace context")
	}
	query := fmt.Sprintf(
		`INSERT INTO %s (
  queue, id, name, version, correlation_id, causation_id, content_type,
  created_at_us, attempt, visible_at_us, lease_token, dead_reason, dead_at_us,
  headers, trace_context, payload
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, %s + ?, '', '', 0, ?, ?, ?)
ON CONFLICT (queue, id) DO NOTHING`,
		q.messagesTable(), q.nowExpr(),
	)
	result, err := execer.ExecContext(
		ctx,
		q.bind(query),
		queue,
		e.ID.String(),
		e.Name,
		e.Version,
		e.CorrelationID.String(),
		e.CausationID.String(),
		e.ContentType,
		e.CreatedAt.UTC().UnixMicro(),
		e.Attempt,
		microseconds(delay),
		headers,
		traceContext,
		e.Payload,
	)
	if err != nil {
		return fmt.Errorf("sqlqueue: publish: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("sqlqueue: publish: %w", err)
	}
	if affected == 0 {
		return staffetta.ErrDuplicateMessage
	}
	return nil
}
