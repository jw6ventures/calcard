package config

import (
	"strings"
	"testing"
)

func setReadSnapshotRequired(t *testing.T) {
	t.Helper()
	t.Setenv("APP_DB_DSN", "postgres://dsn")
	t.Setenv("APP_OAUTH_CLIENT_ID", "client")
	t.Setenv("APP_OAUTH_CLIENT_SECRET", "secret")
	t.Setenv("APP_OAUTH_ISSUER_URL", "https://issuer.example")
	t.Setenv("APP_SESSION_SECRET", strings.Repeat("s", 32))
	t.Setenv("APP_TRUSTED_PROXIES", "127.0.0.1")
	t.Setenv("APP_DB_MAX_OPEN_CONNS", "")
	t.Setenv("APP_DB_MAX_READ_SNAPSHOT_CONNS", "")
}

// DAV read snapshots each hold a pool connection while they read, so their
// cap defaults below the pool size: a fifth of the pool, and at least one
// connection, stays free for sign-in, writes and the readiness check.
func TestLoadDefaultsReadSnapshotConnsBelowThePool(t *testing.T) {
	for _, tt := range []struct {
		maxOpen string
		want    int
	}{
		{"", 20}, // the default pool of 25
		{"10", 8},
		{"4", 3},
		{"2", 1},
		{"0", DefaultReadSnapshotConnsUnboundedPool},
	} {
		t.Run("max_open="+tt.maxOpen, func(t *testing.T) {
			setReadSnapshotRequired(t)
			t.Setenv("APP_DB_MAX_OPEN_CONNS", tt.maxOpen)
			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.DB.MaxReadSnapshotConns != tt.want {
				t.Fatalf("DB.MaxReadSnapshotConns = %d, want %d", cfg.DB.MaxReadSnapshotConns, tt.want)
			}
		})
	}
}

func TestLoadParsesReadSnapshotConns(t *testing.T) {
	setReadSnapshotRequired(t)
	t.Setenv("APP_DB_MAX_OPEN_CONNS", "25")
	t.Setenv("APP_DB_MAX_READ_SNAPSHOT_CONNS", "24")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.DB.MaxReadSnapshotConns != 24 {
		t.Fatalf("DB.MaxReadSnapshotConns = %d, want 24", cfg.DB.MaxReadSnapshotConns)
	}

	t.Setenv("APP_DB_MAX_OPEN_CONNS", "0")
	t.Setenv("APP_DB_MAX_READ_SNAPSHOT_CONNS", "500")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load() with an unbounded pool error = %v", err)
	}
	if cfg.DB.MaxReadSnapshotConns != 500 {
		t.Fatalf("DB.MaxReadSnapshotConns = %d, want 500", cfg.DB.MaxReadSnapshotConns)
	}
}

// A cap that reaches the pool size would let DAV reads take every
// connection, and zero would refuse every DAV read, so both are refused at
// start, as is a pool of one connection that has no room for both.
func TestLoadRejectsReadSnapshotConnsThatTakeThePool(t *testing.T) {
	for _, tt := range []struct {
		name, maxOpen, snapshots, wantErr string
	}{
		{"equal to the pool", "25", "25", "APP_DB_MAX_READ_SNAPSHOT_CONNS (25) must be below APP_DB_MAX_OPEN_CONNS (25)"},
		{"above the pool", "10", "11", "must be below APP_DB_MAX_OPEN_CONNS"},
		{"zero", "25", "0", "APP_DB_MAX_READ_SNAPSHOT_CONNS must be a positive integer"},
		{"negative", "25", "-1", "APP_DB_MAX_READ_SNAPSHOT_CONNS must be a positive integer"},
		{"not a number", "25", "many", "APP_DB_MAX_READ_SNAPSHOT_CONNS must be a positive integer"},
		{"one-connection pool", "1", "", "APP_DB_MAX_OPEN_CONNS must be 0 (no limit) or at least 2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			setReadSnapshotRequired(t)
			t.Setenv("APP_DB_MAX_OPEN_CONNS", tt.maxOpen)
			t.Setenv("APP_DB_MAX_READ_SNAPSHOT_CONNS", tt.snapshots)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Load() error = %v, want substring %q", err, tt.wantErr)
			}
		})
	}
}
