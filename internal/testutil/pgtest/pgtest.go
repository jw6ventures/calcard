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

	_ "github.com/lib/pq"
)

// DSNEnv names the environment variable holding the test database DSN.
const DSNEnv = "CALCARD_TEST_POSTGRES_DSN"

// Schema creates a fresh schema in the database DSNEnv names and returns a DSN whose
// search_path is that schema (URL and key=value DSNs both handled). It skips t when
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

// ApplyFile executes the SQL file at path on db.
func ApplyFile(t testing.TB, db *sql.DB, path string) {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if _, err := db.Exec(string(contents)); err != nil {
		t.Fatalf("apply %s: %v", path, err)
	}
}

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
