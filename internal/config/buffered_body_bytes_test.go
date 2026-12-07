package config

import (
	"strconv"
	"strings"
	"testing"
)

// DAV requests hold their bodies in memory from before they wait for
// admission until their handlers return, so the memory they may hold at once
// defaults to a bound that admits several bodies of the largest size.
func TestLoadDefaultsBufferedBodyBytes(t *testing.T) {
	setReadSnapshotRequired(t)
	t.Setenv("APP_DAV_MAX_BUFFERED_BODY_BYTES", "")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.DAV.MaxBufferedBodyBytes != 64<<20 {
		t.Fatalf("DAV.MaxBufferedBodyBytes = %d, want %d", cfg.DAV.MaxBufferedBodyBytes, 64<<20)
	}
}

func TestLoadParsesBufferedBodyBytes(t *testing.T) {
	for _, want := range []int64{MaxDAVRequestBodyBytes, 1 << 30} {
		setReadSnapshotRequired(t)
		t.Setenv("APP_DAV_MAX_BUFFERED_BODY_BYTES", strconv.FormatInt(want, 10))
		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load() with %d error = %v", want, err)
		}
		if cfg.DAV.MaxBufferedBodyBytes != want {
			t.Fatalf("DAV.MaxBufferedBodyBytes = %d, want %d", cfg.DAV.MaxBufferedBodyBytes, want)
		}
	}
}

// A bound below one request's 10 MiB could never hold the largest body the
// server accepts, and there is no unlimited setting, so both are refused at
// start along with anything that is not a byte count.
func TestLoadRejectsBufferedBodyBytesBelowOneRequest(t *testing.T) {
	for _, value := range []string{"0", "-1", strconv.FormatInt(MaxDAVRequestBodyBytes-1, 10), "64MiB", "lots"} {
		t.Run(value, func(t *testing.T) {
			setReadSnapshotRequired(t)
			t.Setenv("APP_DAV_MAX_BUFFERED_BODY_BYTES", value)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), "APP_DAV_MAX_BUFFERED_BODY_BYTES must be an integer of at least 10485760") {
				t.Fatalf("Load() error = %v, want the APP_DAV_MAX_BUFFERED_BODY_BYTES bound", err)
			}
		})
	}
}
