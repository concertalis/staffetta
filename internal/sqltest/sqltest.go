// Package sqltest holds helpers for tests that need a real SQL driver.
//
// It lives in internal/ so nothing outside the repository can import it. The
// tests in this module use the local Staffetta module through a replace
// directive and Persistence's SQLite and PostgreSQL adapters at v0.1.0.
package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/concertalis/persistence/postgres"
	"github.com/concertalis/persistence/sqlite"
	"github.com/concertalis/staffetta"
)

// PostgresDSNEnv holds the connection string for tests that need PostgreSQL.
const PostgresDSNEnv = "STAFFETTA_POSTGRES_DSN"

// RequirePostgresEnv makes a missing PostgreSQL server a test failure.
const RequirePostgresEnv = "STAFFETTA_REQUIRE_POSTGRES"

// Prefix returns a fresh table prefix for one test or transport. It starts
// with a letter and contains only lowercase letters, digits and underscores.
func Prefix() string {
	return "sq_" + strings.ReplaceAll(uuid.New().String(), "-", "") + "_"
}

// SQLitePath returns a fresh database file path inside the test's temporary
// directory.
func SQLitePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "staffetta.db")
}

// OpenSQLite opens a SQLite database file for a test. The database is closed
// when the test ends, after checking that no connection is still in use.
func OpenSQLite(t *testing.T, path string, opts ...sqlite.Option) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(path, opts...)
	if err != nil {
		t.Fatalf("open SQLite database: %v", err)
	}
	CloseAtEnd(t, db)
	return db
}

// RequirePostgresDSN returns the PostgreSQL DSN or stops the test. Without
// STAFFETTA_POSTGRES_DSN the test is skipped with a clear message. When
// STAFFETTA_REQUIRE_POSTGRES is set, a missing DSN is a failure instead.
func RequirePostgresDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv(PostgresDSNEnv)
	if strings.TrimSpace(dsn) != "" {
		return dsn
	}
	if strings.TrimSpace(os.Getenv(RequirePostgresEnv)) != "" {
		t.Fatalf("%s is set but %s is empty; start PostgreSQL or unset %s", RequirePostgresEnv, PostgresDSNEnv, RequirePostgresEnv)
	}
	t.Skipf("PostgreSQL tests skipped: set %s or run xdrun test:postgres", PostgresDSNEnv)
	return ""
}

// OpenPostgres opens a connection pool to the PostgreSQL server at dsn. The
// pool is closed when the test ends, after checking no connection is in use.
func OpenPostgres(t *testing.T, dsn string, opts ...postgres.Option) *sql.DB {
	t.Helper()
	db, err := postgres.Open(dsn, opts...)
	if err != nil {
		t.Fatalf("open PostgreSQL database: %v", err)
	}
	CloseAtEnd(t, db)
	return db
}

// RequirePostgres opens a PostgreSQL pool for a test or skips it when no
// server is configured.
func RequirePostgres(t *testing.T, opts ...postgres.Option) *sql.DB {
	t.Helper()
	return OpenPostgres(t, RequirePostgresDSN(t), opts...)
}

// CloseAtEnd closes db when the test ends. It reports a failure when a
// connection is still in use before the close.
func CloseAtEnd(t *testing.T, db *sql.DB) {
	t.Helper()
	t.Cleanup(func() {
		if inUse := db.Stats().InUse; inUse != 0 {
			t.Errorf("database has %d connection(s) in use at the end of the test", inUse)
		}
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})
}

// ClosingTransport closes the transport and then its database pool. It lets a
// conformance factory own both without exposing the database to the suite.
type ClosingTransport struct {
	staffetta.Transport
	db    *sql.DB
	err   error
	once  sync.Once
	inUse int
}

// WrapTransport returns a transport whose Close also closes db.
func WrapTransport(transport staffetta.Transport, db *sql.DB) *ClosingTransport {
	return &ClosingTransport{Transport: transport, db: db}
}

// Close stops the transport and closes the database pool once.
func (c *ClosingTransport) Close() error {
	c.once.Do(func() {
		transportErr := c.Transport.Close()
		c.inUse = settledInUse(c.db)
		dbErr := c.db.Close()
		c.err = errors.Join(transportErr, dbErr)
	})
	return c.err
}

// settledInUse returns the connections still in use after giving receivers
// that Close has just woken up to two seconds to hand theirs back.
func settledInUse(db *sql.DB) int {
	deadline := time.Now().Add(2 * time.Second)
	for db.Stats().InUse != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	return db.Stats().InUse
}

// InUseAtClose returns the number of database connections that were still in
// use after the transport stopped.
func (c *ClosingTransport) InUseAtClose() int {
	return c.inUse
}

// Pinger checks that db answers a simple query. It is used by the helper test.
func Pinger(ctx context.Context, db *sql.DB) error {
	var one int
	if err := db.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		return fmt.Errorf("ping query: %w", err)
	}
	if one != 1 {
		return fmt.Errorf("ping query returned %d, want 1", one)
	}
	return nil
}
