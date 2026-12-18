// Package pgtest bootstraps the PostgreSQL-backed tests: each test gets a fresh
// schema in the database CALCARD_TEST_POSTGRES_DSN names, dropped when it ends.
package pgtest

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/config"
	_ "github.com/lib/pq"
)

// DSNEnv names the environment variable holding the test database DSN.
const DSNEnv = "CALCARD_TEST_POSTGRES_DSN"

// Schema creates a fresh schema in the database DSNEnv names and returns a DSN whose
// search_path is that schema (URL and key=value DSNs both handled). Unless DSNEnv
// chooses binary_parameters itself, the DSN turns it on, as the server's
// connector does, so the tests speak the protocol the server does. It skips t when
// DSNEnv is unset, fails when the database is unreachable, and drops the schema in
// t.Cleanup, after cleanups registered later, so a pool opened afterwards and closed
// by Cleanup is closed first.
func Schema(t testing.TB, prefix string) (dsn string) {
	t.Helper()
	base := os.Getenv(DSNEnv)
	if base == "" {
		t.Skip(DSNEnv + " is unset; set it to run the PostgreSQL-backed tests")
	}
	schema := fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	admin, err := sql.Open("postgres", base)
	if err != nil {
		t.Fatalf("open PostgreSQL: %v", err)
	}
	if err := admin.Ping(); err != nil {
		admin.Close()
		t.Fatalf("ping PostgreSQL: %v", err)
	}
	if _, err := admin.Exec(`CREATE SCHEMA ` + schema); err != nil {
		admin.Close()
		t.Fatalf("create schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
		admin.Close()
	})
	base, err = config.WithDefaultBinaryParameters(base)
	if err != nil {
		t.Fatalf("parse %s: %v", DSNEnv, err)
	}
	if strings.HasPrefix(base, "postgres://") || strings.HasPrefix(base, "postgresql://") {
		parsed, err := url.Parse(base)
		if err != nil {
			t.Fatalf("parse %s: %v", DSNEnv, err)
		}
		query := parsed.Query()
		query.Set("search_path", schema)
		parsed.RawQuery = query.Encode()
		return parsed.String()
	}
	return base + " search_path=" + schema
}

// ApplyFile executes the SQL file at path on db, then moves the sequences of
// db's schema to the schema's own range of IDs (startSequencesApartQuery).
func ApplyFile(t testing.TB, db *sql.DB, path string) {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if _, err := db.Exec(string(contents)); err != nil {
		t.Fatalf("apply %s: %v", path, err)
	}
	if _, err := db.Exec(startSequencesApartQuery); err != nil {
		t.Fatalf("start the sequences %s created apart: %v", path, err)
	}
}

// startSequencesApartQuery advances every sequence of the current schema that
// has not passed it to the start of a range of IDs the schema's name picks.
// Advisory locks belong to the database, not to a schema, and the store keys
// them on DAV paths and object names built from row IDs. Numbered from 1 in
// every schema, the rows of tests running at the same time, in other packages
// or processes, take one another's locks: a test holding a lock until its own
// write queues on it can find that write queued instead behind a session of
// another test's that waits on the holder, a cycle through the clients that
// PostgreSQL cannot detect. The 2^32 ranges are 2^20 IDs wide, so two schemas
// share one with probability 2^-32, and end below 2^53, so an ID stays exact
// as a JSON number.
const startSequencesApartQuery = `
SELECT setval(format('%I.%I', s.schemaname, s.sequencename)::regclass, r.start)
FROM pg_sequences AS s,
     (SELECT ((hashtextextended(current_schema(), 0) & 4294967295) + 1) << 20 AS start) AS r
WHERE s.schemaname = current_schema() AND coalesce(s.last_value, 0) < r.start`

// Open is Schema plus a pool over it with schemaFile applied (empty: none).
// maxConns > 0 sets SetMaxOpenConns; the pool is closed by t.Cleanup.
func Open(t testing.TB, prefix, schemaFile string, maxConns int) *sql.DB {
	t.Helper()
	pool, err := sql.Open("postgres", Schema(t, prefix))
	if err != nil {
		t.Fatalf("open PostgreSQL schema: %v", err)
	}
	t.Cleanup(func() { pool.Close() })
	if schemaFile != "" {
		ApplyFile(t, pool, schemaFile)
	}
	if maxConns > 0 {
		pool.SetMaxOpenConns(maxConns)
	}
	return pool
}

// RepoPath joins elem onto the module root, found by walking up from the working
// directory to go.mod.
func RepoPath(t testing.TB, elem ...string) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("working directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return filepath.Join(append([]string{dir}, elem...)...)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod above the working directory")
		}
		dir = parent
	}
}
