package sqltest

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/concertalis/staffetta"
)

func TestPrefixStaysWithinIdentifierLimitAndGrammar(t *testing.T) {
	t.Parallel()

	prefix := Prefix()
	if len(prefix) > 48 {
		t.Errorf("prefix %q is %d bytes, want at most 48", prefix, len(prefix))
	}
	if prefix[0] < 'a' || prefix[0] > 'z' {
		t.Errorf("prefix %q does not start with a lowercase letter", prefix)
	}
	for _, letter := range prefix {
		if (letter < 'a' || letter > 'z') && (letter < '0' || letter > '9') && letter != '_' {
			t.Errorf("prefix %q contains %q", prefix, letter)
		}
	}
	if Prefix() == prefix {
		t.Error("two Prefix calls returned the same prefix")
	}
}

func TestSQLitePathIsInsideTemporaryDirectory(t *testing.T) {
	t.Parallel()

	path := SQLitePath(t)
	if filepath.Base(path) != "staffetta.db" {
		t.Errorf("path = %q, want a file named staffetta.db", path)
	}
}

func TestOpenSQLiteAndPing(t *testing.T) {
	t.Parallel()

	db := OpenSQLite(t, SQLitePath(t))
	if err := Pinger(t.Context(), db); err != nil {
		t.Fatalf("ping SQLite: %v", err)
	}
	if inUse := db.Stats().InUse; inUse != 0 {
		t.Errorf("SQLite database has %d connection(s) in use after the query", inUse)
	}
}

func TestWrapTransportClosesDatabase(t *testing.T) {
	t.Parallel()

	db := OpenSQLite(t, SQLitePath(t))
	transport := &closedRecorder{}
	wrapped := WrapTransport(transport, db)
	if err := wrapped.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := wrapped.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if transport.closes != 1 {
		t.Errorf("transport Close calls = %d, want 1", transport.closes)
	}
	if inUse := wrapped.InUseAtClose(); inUse != 0 {
		t.Errorf("InUseAtClose = %d, want 0", inUse)
	}
	if err := Pinger(t.Context(), db); err == nil {
		t.Error("database still answers after its pool was closed")
	}
}

func TestRequirePostgresSkipOrConnect(t *testing.T) {
	t.Parallel()

	dsn := RequirePostgresDSN(t)
	if !strings.Contains(dsn, "postgres") {
		t.Errorf("DSN does not look like a PostgreSQL connection string")
	}
	db := OpenPostgres(t, dsn)
	if err := Pinger(t.Context(), db); err != nil {
		t.Fatalf("ping PostgreSQL: %v", err)
	}
	if inUse := db.Stats().InUse; inUse != 0 {
		t.Errorf("PostgreSQL database has %d connection(s) in use after the query", inUse)
	}
}

type closedRecorder struct {
	staffetta.Transport
	closes int
}

func (c *closedRecorder) Close() error {
	c.closes++
	return nil
}
