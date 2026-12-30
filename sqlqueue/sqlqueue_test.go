package sqlqueue_test

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/concertalis/staffetta"
	"github.com/concertalis/staffetta/sqlqueue"
)

func TestNewValidatesArguments(t *testing.T) {
	t.Parallel()

	db := new(sql.DB)
	if _, err := sqlqueue.New(nil, sqlqueue.SQLite, sqlqueue.Options{}); err == nil {
		t.Error("New(nil database) returned nil error")
	}
	for _, dialect := range []sqlqueue.Dialect{0, -1, 3} {
		if _, err := sqlqueue.New(db, dialect, sqlqueue.Options{}); err == nil {
			t.Errorf("New with dialect %d returned nil error", dialect)
		}
	}
	longPrefix := "a" + strings.Repeat("b", 47)
	if _, err := sqlqueue.New(db, sqlqueue.SQLite, sqlqueue.Options{TablePrefix: longPrefix}); err != nil {
		t.Errorf("New with a 48-byte prefix: %v", err)
	}
	invalidPrefixes := []string{
		"Upper", "1leading", "with-dash", "with space", "dot.ted", "a" + strings.Repeat("b", 48), "_leading", "é",
	}
	for _, prefix := range invalidPrefixes {
		if _, err := sqlqueue.New(db, sqlqueue.SQLite, sqlqueue.Options{TablePrefix: prefix}); err == nil {
			t.Errorf("New with prefix %q returned nil error", prefix)
		}
	}
	if _, err := sqlqueue.New(db, sqlqueue.SQLite, sqlqueue.Options{MaxPayloadBytes: -1}); err == nil {
		t.Error("New with negative MaxPayloadBytes returned nil error")
	}
	if _, err := sqlqueue.New(db, sqlqueue.SQLite, sqlqueue.Options{PollInterval: -time.Millisecond}); err == nil {
		t.Error("New with negative PollInterval returned nil error")
	}
}

func TestDefaultsAndCapabilities(t *testing.T) {
	t.Parallel()

	queue, err := sqlqueue.New(new(sql.DB), sqlqueue.PostgreSQL, sqlqueue.Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	capabilities := queue.Capabilities()
	if !capabilities.Durable || !capabilities.LeaseExtension || !capabilities.DelayedDelivery {
		t.Errorf("capabilities = %+v, want durable, extendable and delayed", capabilities)
	}
	if capabilities.MaxPayloadBytes != 1<<20 {
		t.Errorf("MaxPayloadBytes = %d, want %d", capabilities.MaxPayloadBytes, 1<<20)
	}

	custom, err := sqlqueue.New(new(sql.DB), sqlqueue.SQLite, sqlqueue.Options{MaxPayloadBytes: 1234})
	if err != nil {
		t.Fatalf("New with custom limit: %v", err)
	}
	if custom.Capabilities().MaxPayloadBytes != 1234 {
		t.Errorf("custom MaxPayloadBytes = %d, want 1234", custom.Capabilities().MaxPayloadBytes)
	}
}

func TestSchemaNamesAndCopy(t *testing.T) {
	t.Parallel()

	identifier := regexp.MustCompile(`CREATE (?:TABLE|INDEX) IF NOT EXISTS ([a-z0-9_]+)`)
	for _, dialect := range []sqlqueue.Dialect{sqlqueue.SQLite, sqlqueue.PostgreSQL} {
		longPrefix := "a" + strings.Repeat("b", 47)
		queue, err := sqlqueue.New(new(sql.DB), dialect, sqlqueue.Options{TablePrefix: longPrefix})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		schema := queue.Schema()
		wantStatements := 5
		if dialect == sqlqueue.SQLite {
			wantStatements++
		}
		if len(schema) != wantStatements {
			t.Fatalf("dialect %d: Schema has %d statements, want %d", dialect, len(schema), wantStatements)
		}
		joined := strings.Join(schema, "\n")
		if !strings.Contains(joined, longPrefix+"messages") || !strings.Contains(joined, longPrefix+"processed") {
			t.Errorf("dialect %d: schema does not use the prefix:\n%s", dialect, joined)
		}
		for _, match := range identifier.FindAllStringSubmatch(joined, -1) {
			if name := match[1]; len(name) > 63 {
				t.Errorf("dialect %d: identifier %q is %d bytes, want at most 63", dialect, name, len(name))
			}
		}
		schema[0] = "changed"
		if queue.Schema()[0] == "changed" {
			t.Errorf("dialect %d: Schema returned the queue's own slice", dialect)
		}
	}
}

func TestClosedQueueRejectsCalls(t *testing.T) {
	t.Parallel()

	queue, err := sqlqueue.New(new(sql.DB), sqlqueue.SQLite, sqlqueue.Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := queue.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := queue.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	ctx := context.Background()
	checks := map[string]error{
		"Publish":              queue.Publish(ctx, "jobs", staffetta.Envelope{}, 0),
		"In(nil).Publish":      queue.In(nil).Publish(ctx, "jobs", staffetta.Envelope{}, 0),
		"CreateSchema":         queue.CreateSchema(ctx),
		"FirstTime":            firstTimeError(queue, ctx),
		"ForgetProcessed":      forgetProcessedError(queue, ctx),
		"ReplayDeadLetters":    queue.ReplayDeadLetters(ctx, "jobs", nil),
		"Ack":                  queue.Ack(ctx, staffetta.Lease{Token: "token"}),
		"Retry":                queue.Retry(ctx, staffetta.Lease{Token: "token"}, 0),
		"DeadLetter":           queue.DeadLetter(ctx, staffetta.Lease{Token: "token"}, staffetta.ReasonAttempts),
		"Extend":               extendError(queue, ctx),
		"Counts":               countsError(queue, ctx),
		"DeadLetters":          deadLettersError(queue, ctx),
		"Receive cancelled":    receiveError(queue, ctx),
		"Receive deadline ctx": receiveContextError(queue),
	}
	for name, err := range checks {
		if !errors.Is(err, staffetta.ErrClosed) {
			t.Errorf("%s after Close = %v, want ErrClosed", name, err)
		}
	}
	if len(queue.Schema()) == 0 {
		t.Error("Schema after Close returned no statements")
	}
	if queue.Capabilities().MaxPayloadBytes != 1<<20 {
		t.Error("Capabilities changed after Close")
	}
}

func firstTimeError(queue *sqlqueue.Queue, ctx context.Context) error {
	_, err := queue.FirstTime(ctx, new(sql.Tx), "worker", "key")
	return err
}

func forgetProcessedError(queue *sqlqueue.Queue, ctx context.Context) error {
	_, err := queue.ForgetProcessed(ctx, time.Now())
	return err
}

func extendError(queue *sqlqueue.Queue, ctx context.Context) error {
	_, err := queue.Extend(ctx, staffetta.Lease{Token: "token"}, time.Second)
	return err
}

func countsError(queue *sqlqueue.Queue, ctx context.Context) error {
	_, err := queue.Counts(ctx, "jobs")
	return err
}

func deadLettersError(queue *sqlqueue.Queue, ctx context.Context) error {
	_, err := queue.DeadLetters(ctx, "jobs", 10)
	return err
}

func receiveError(queue *sqlqueue.Queue, ctx context.Context) error {
	_, err := queue.Receive(ctx, "jobs", time.Second)
	return err
}

func receiveContextError(queue *sqlqueue.Queue) error {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := queue.Receive(ctx, "jobs", time.Second)
	return err
}
