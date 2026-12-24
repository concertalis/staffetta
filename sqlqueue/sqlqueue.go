// Package sqlqueue implements a durable Staffetta transport and transactional
// outbox in a table of the application's own SQLite or PostgreSQL database.
//
// The package imports only the standard library. The application passes its
// own *sql.DB; Queue never opens or closes the database.
//
// A message sent with Queue.In(tx) inside an application transaction is saved
// with the application's rows on commit and disappears on rollback. Delivery
// is at least once: a message can run more than once, and FirstTime records a
// processed key in the same transaction to skip a repeated delivery.
package sqlqueue

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/concertalis/staffetta"
)

// Querier is the query surface shared by *sql.DB, *sql.Conn, *sql.Tx and
// *persistence.Tx. It is declared here so sqlqueue never imports a driver or
// Persistence.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Dialect names a supported database. The zero value is refused.
type Dialect int

// Supported dialects.
const (
	SQLite Dialect = iota + 1
	PostgreSQL
)

const (
	defaultTablePrefix     = "staffetta_"
	defaultMaxPayloadBytes = 1 << 20
	defaultPollInterval    = 20 * time.Millisecond
	maxPrefixLength        = 48
	claimTimeout           = 5 * time.Second
	advisoryLockKey        = int64(0x5354414646455454)
)

var prefixPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// Options configures a Queue. Zero values use the defaults: TablePrefix
// "staffetta_", MaxPayloadBytes 1 MiB and PollInterval 20 ms.
type Options struct {
	TablePrefix     string
	MaxPayloadBytes int
	PollInterval    time.Duration
}

// Counts is the number of messages on a queue by state.
type Counts struct {
	Waiting int
	Leased  int
	Delayed int
	Dead    int
}

// DeadLetter is the operator view of one dead letter. It never carries a
// payload or headers.
type DeadLetter struct {
	Time    time.Time
	Name    string
	Reason  staffetta.Reason
	Version int
	Attempt int
	ID      uuid.UUID
}

// Queue is a SQL Staffetta transport. It implements staffetta.Transport and
// is safe for concurrent use when the database is.
type Queue struct {
	closeCtx    context.Context
	db          *sql.DB
	closeCancel context.CancelFunc
	writing     chan struct{}
	prefix      string
	schema      []string
	dialect     Dialect
	maxPayload  int
	poll        time.Duration
	closeOnce   sync.Once
	closed      atomic.Bool
}

var (
	_ staffetta.Transport = (*Queue)(nil)
	_ staffetta.Publisher = (*Queue)(nil)
)

// New returns a queue over db and dialect. The database must not be nil, the
// dialect must be SQLite or PostgreSQL, and the options must be valid.
func New(db *sql.DB, dialect Dialect, options Options) (*Queue, error) {
	if db == nil {
		return nil, errors.New("sqlqueue: nil database")
	}
	if dialect != SQLite && dialect != PostgreSQL {
		return nil, errors.New("sqlqueue: unknown dialect")
	}
	prefix := options.TablePrefix
	if prefix == "" {
		prefix = defaultTablePrefix
	}
	if len(prefix) > maxPrefixLength || !prefixPattern.MatchString(prefix) {
		return nil, errors.New("sqlqueue: table prefix must start with a lowercase letter, contain only lowercase letters, digits and underscores, and be at most 48 bytes")
	}
	maxPayload := options.MaxPayloadBytes
	if maxPayload < 0 {
		return nil, errors.New("sqlqueue: max payload bytes must not be negative")
	}
	if maxPayload == 0 {
		maxPayload = defaultMaxPayloadBytes
	}
	poll := options.PollInterval
	if poll < 0 {
		return nil, errors.New("sqlqueue: poll interval must not be negative")
	}
	if poll == 0 {
		poll = defaultPollInterval
	}
	closeCtx, closeCancel := context.WithCancel(context.Background())
	queue := &Queue{
		db:          db,
		dialect:     dialect,
		prefix:      prefix,
		maxPayload:  maxPayload,
		poll:        poll,
		closeCtx:    closeCtx,
		closeCancel: closeCancel,
		writing:     make(chan struct{}, 1),
	}
	queue.schema = buildSchema(dialect, prefix)
	return queue, nil
}

// Capabilities reports that the queue is durable, can extend leases and delay
// messages, and bounds payloads.
func (q *Queue) Capabilities() staffetta.Capabilities {
	if q == nil {
		return staffetta.Capabilities{}
	}
	return staffetta.Capabilities{
		Durable:         true,
		LeaseExtension:  true,
		DelayedDelivery: true,
		MaxPayloadBytes: q.maxPayload,
	}
}

// Close stops the queue and wakes waiting receivers. It does not close the
// database. Calling Close more than once is fine.
func (q *Queue) Close() error {
	if q == nil {
		return nil
	}
	q.closeOnce.Do(func() {
		q.closed.Store(true)
		q.closeCancel()
	})
	return nil
}

func (q *Queue) isClosed() bool {
	return q == nil || q.closed.Load()
}

// checkCall refuses a nil context, a closed queue and an ended context.
func (q *Queue) checkCall(ctx context.Context) error {
	if ctx == nil {
		return errors.New("sqlqueue: nil context")
	}
	if q.isClosed() {
		return staffetta.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

// mergeCancel returns a context that ends when parent or stop ends. The stop
// callback is released by the returned cancel function.
func mergeCancel(parent, stop context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	stopFunc := context.AfterFunc(stop, cancel)
	return ctx, func() {
		stopFunc()
		cancel()
	}
}

func (q *Queue) nowExpr() string {
	if q.dialect == PostgreSQL {
		return "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint"
	}
	return "CAST(round(unixepoch('subsec') * 1000000) AS INTEGER)"
}

// bind converts the ? placeholders used in the static queries to Postgres
// numbered placeholders. SQLite queries are returned unchanged.
func (q *Queue) bind(query string) string {
	if q.dialect != PostgreSQL {
		return query
	}
	var out strings.Builder
	out.Grow(len(query) + 8)
	index := 1
	for _, letter := range query {
		if letter == '?' {
			out.WriteByte('$')
			out.WriteString(strconv.Itoa(index))
			index++
			continue
		}
		out.WriteRune(letter)
	}
	return out.String()
}

// microseconds converts a duration to the stored whole microseconds. A
// positive duration shorter than a microsecond becomes one microsecond.
func microseconds(d time.Duration) int64 {
	us := d.Microseconds()
	if d > 0 && us == 0 {
		return 1
	}
	return us
}

// isNilValue reports whether v is nil, including a nil pointer stored in an
// interface.
func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	value := reflect.ValueOf(v)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func validReason(reason staffetta.Reason) bool {
	switch reason {
	case staffetta.ReasonAttempts, staffetta.ReasonPermanent, staffetta.ReasonInvalidEnvelope, staffetta.ReasonDecode:
		return true
	default:
		return false
	}
}
