package probe

import (
	"context"
	"database/sql"
	"time"
	"uuid"
)

// SQLQueueQuerier mirrors the query surface sqlqueue declares so it does not
// import Persistence. It is a distinct type from Querier in the root probe so
// the package keeps compiling its own copy of the public API.
type SQLQueueQuerier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Dialect is the database dialect for the SQL queue.
type Dialect int

// SQL queue dialects. The zero value is refused.
const (
	SQLite Dialect = iota + 1
	PostgreSQL
)

// SQLQueueOptions configures a SQL queue.
type SQLQueueOptions struct {
	TablePrefix     string
	MaxPayloadBytes int
	PollInterval    time.Duration
}

// SQLQueueCounts is the number of messages on a queue by state.
type SQLQueueCounts struct {
	Waiting int
	Leased  int
	Delayed int
	Dead    int
}

// SQLQueueDeadLetter is the operator view of one dead letter.
type SQLQueueDeadLetter struct {
	Time    time.Time
	Name    string
	Reason  Reason
	Version int
	Attempt int
	ID      uuid.UUID
}

// SQLQueue mirrors the exported surface of package sqlqueue.
type SQLQueue struct{}

// New returns a SQL queue over db. The signature mirrors sqlqueue.New.
func New(_ *sql.DB, _ Dialect, _ SQLQueueOptions) (*SQLQueue, error) {
	return &SQLQueue{}, nil
}

// Publish sends a message.
func (q *SQLQueue) Publish(_ context.Context, _ string, _ Envelope, _ time.Duration) error {
	return nil
}

// Receive leases one message.
func (q *SQLQueue) Receive(_ context.Context, _ string, _ time.Duration) (Delivery, error) {
	return Delivery{}, nil
}

// Extend pushes out a lease.
func (q *SQLQueue) Extend(_ context.Context, _ Lease, _ time.Duration) (time.Time, error) {
	return time.Time{}, nil
}

// Ack removes a leased message.
func (q *SQLQueue) Ack(_ context.Context, _ Lease) error { return nil }

// Retry releases a lease for later delivery.
func (q *SQLQueue) Retry(_ context.Context, _ Lease, _ time.Duration) error { return nil }

// DeadLetter moves a leased message to the dead letters.
func (q *SQLQueue) DeadLetter(_ context.Context, _ Lease, _ Reason) error { return nil }

// Capabilities reports what the queue supports.
func (q *SQLQueue) Capabilities() Capabilities {
	return Capabilities{Durable: true, LeaseExtension: true, DelayedDelivery: true}
}

// Close stops the queue.
func (q *SQLQueue) Close() error { return nil }

// In returns a Publisher that sends through tx.
func (q *SQLQueue) In(_ SQLQueueQuerier) Publisher { return q }

// FirstTime records a processed key inside tx.
func (q *SQLQueue) FirstTime(_ context.Context, _ SQLQueueQuerier, _, _ string) (bool, error) {
	return true, nil
}

// ForgetProcessed deletes processed keys recorded before the given time.
func (q *SQLQueue) ForgetProcessed(_ context.Context, _ time.Time) (int64, error) {
	return 0, nil
}

// Schema returns the DDL statements for the application's migrations.
func (q *SQLQueue) Schema() []string { return nil }

// CreateSchema creates the tables and indexes.
func (q *SQLQueue) CreateSchema(_ context.Context) error { return nil }

// Counts returns the message counts for a queue.
func (q *SQLQueue) Counts(_ context.Context, _ string) (SQLQueueCounts, error) {
	return SQLQueueCounts{}, nil
}

// DeadLetters lists dead letters for a queue.
func (q *SQLQueue) DeadLetters(_ context.Context, _ string, _ int) ([]SQLQueueDeadLetter, error) {
	return nil, nil
}

// ReplayDeadLetters puts named dead letters back on a queue.
func (q *SQLQueue) ReplayDeadLetters(_ context.Context, _ string, _ []uuid.UUID) error {
	return nil
}

var (
	_ Transport = (*SQLQueue)(nil)
	_ Publisher = (*SQLQueue)(nil)
)
