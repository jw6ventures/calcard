package main

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/ical"
	jw6_utils "github.com/jw6ventures/jw6-go-utils"
)

func TestOpenTrafficCaptureFileAppendsAndRestrictsPermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "traffic.jsonl")
	if err := os.WriteFile(path, []byte("existing\n"), 0o644); err != nil {
		t.Fatalf("seed capture file: %v", err)
	}

	file, err := openTrafficCaptureFile(path)
	if err != nil {
		t.Fatalf("openTrafficCaptureFile() error = %v", err)
	}
	if _, err := file.WriteString("new\n"); err != nil {
		t.Fatalf("write capture: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close capture: %v", err)
	}

	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read capture: %v", err)
	}
	if string(body) != "existing\nnew\n" {
		t.Fatalf("capture contents = %q", body)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat capture: %v", err)
	}
	if permissions := info.Mode().Perm(); permissions != 0o600 {
		t.Fatalf("capture permissions = %o, want 600", permissions)
	}
}

// The server embeds Go's time zone database, so every zone it resolves -- the
// backward-compatible names clients still write, such as US/Eastern, among
// them -- resolves on any host, and every reader of a calendar object reads
// such a TZID the same way, through ical.HostLocation.
func TestServerResolvesBackwardZoneNamesOnAnyHost(t *testing.T) {
	database := embeddedZoneDatabase(t)
	for alias, zone := range backwardZoneNames {
		assertSameOffsets(t, alias, embeddedLocation(t, database, alias), zone, embeddedLocation(t, database, zone))

		aliasLoc, ok := ical.HostLocation(alias)
		if !ok {
			t.Fatalf("%s does not resolve", alias)
		}
		zoneLoc, _ := ical.HostLocation(zone)
		assertSameOffsets(t, alias, aliasLoc, zone, zoneLoc)
	}
}

var backwardZoneNames = map[string]string{
	"US/Eastern": "America/New_York", "US/Central": "America/Chicago",
	"US/Mountain": "America/Denver", "US/Pacific": "America/Los_Angeles",
}

// embeddedZoneDatabase is the time zone database time/tzdata embeds in this
// test binary, which links the server package's imports. time.LoadLocation
// reads a host's zoneinfo files before the embedded copy, so on a host that
// has them the copy never answers a lookup; the copy is instead read from the
// binary, where time/tzdata stores it as one zip archive.
func embeddedZoneDatabase(t *testing.T) *zip.Reader {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locate test binary: %v", err)
	}
	image, err := os.ReadFile(executable)
	if err != nil {
		t.Fatalf("read test binary: %v", err)
	}
	const endRecordLength = 22
	endSignature := []byte("PK\x05\x06")
	for end := bytes.LastIndex(image, endSignature); end >= 0; end = bytes.LastIndex(image[:end], endSignature) {
		if end+endRecordLength > len(image) {
			continue
		}
		directorySize := int(binary.LittleEndian.Uint32(image[end+12:]))
		directoryOffset := int(binary.LittleEndian.Uint32(image[end+16:]))
		start := end - directorySize - directoryOffset
		if start < 0 {
			continue
		}
		archive := image[start : end+endRecordLength]
		database, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
		if err != nil {
			continue
		}
		if _, err := database.Open("America/New_York"); err == nil {
			return database
		}
	}
	t.Fatal("the binary carries no time zone database; cmd/server must import time/tzdata")
	return nil
}

func embeddedLocation(t *testing.T, database *zip.Reader, name string) *time.Location {
	t.Helper()
	file, err := database.Open(name)
	if err != nil {
		t.Fatalf("the embedded database does not hold %s: %v", name, err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil {
		t.Fatalf("read embedded %s: %v", name, err)
	}
	loc, err := time.LoadLocationFromTZData(name, data)
	if err != nil {
		t.Fatalf("load embedded %s: %v", name, err)
	}
	return loc
}

func assertSameOffsets(t *testing.T, alias string, aliasLoc *time.Location, zone string, zoneLoc *time.Location) {
	t.Helper()
	for _, at := range []time.Time{time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC), time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC)} {
		_, aliasOffset := at.In(aliasLoc).Zone()
		_, zoneOffset := at.In(zoneLoc).Zone()
		if aliasOffset != zoneOffset {
			t.Errorf("%s keeps offset %d at %v, %s keeps %d", alias, aliasOffset, at, zone, zoneOffset)
		}
	}
}

// CalCard runs as a single instance, so the startup line states the limits it
// enforces and says nothing of scaling them by a replica count.
func TestLimitsStartupLine(t *testing.T) {
	tests := []struct {
		name string
		cfg  func(*config.Config)
		want []string
	}{
		{
			name: "bounded pool",
			cfg: func(c *config.Config) {
				c.DB.MaxOpenConns = 25
				c.DB.MaxIdleConns = 10
				c.DB.ConnMaxLifetime = 30 * time.Minute
				c.DAV.MaxBufferedBodyBytes = 64 << 20
			},
			want: []string{"max open 25", "max idle 10", "conn max lifetime 30m0s",
				"DAV buffered request bodies 67108864 bytes",
				"auth 5 req/s burst 10", "DAV and API 20 req/s burst 100", "per client IP"},
		},
		{
			name: "unlimited pool",
			cfg:  func(c *config.Config) { c.DB.MaxOpenConns = 0 },
			want: []string{"max open unlimited"},
		},
		{
			name: "limiter off",
			cfg:  func(c *config.Config) { c.RateLimit.AuthRPS = 0 },
			want: []string{"auth off", "DAV and API 20 req/s burst 100"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.RateLimit.AuthRPS = 5
			cfg.RateLimit.AuthBurst = 10
			cfg.RateLimit.DAVRPS = 20
			cfg.RateLimit.DAVBurst = 100
			tt.cfg(cfg)

			logger := &recordingLogger{}
			logLimits(logger, cfg)
			if len(logger.entries) != 1 || logger.entries[0].level != jw6_utils.Info {
				t.Fatalf("logged %#v, want one Info line", logger.entries)
			}
			for _, want := range tt.want {
				if !strings.Contains(logger.entries[0].message, want) {
					t.Errorf("startup line %q does not mention %q", logger.entries[0].message, want)
				}
			}
			for _, unwanted := range []string{"replica", "fleet", "multiply"} {
				if strings.Contains(logger.entries[0].message, unwanted) {
					t.Errorf("startup line %q mentions %q", logger.entries[0].message, unwanted)
				}
			}
		})
	}
}

// Accepting Basic over plain HTTP sends the password and every calendar and
// contact byte in cleartext, so every start with it enabled says so at Warn,
// and a start without it says nothing.
func TestInsecureBasicStartupWarning(t *testing.T) {
	enabled := &config.Config{}
	enabled.DAV.InsecureBasicEnabled = true

	logger := &recordingLogger{}
	logInsecureBasicWarning(logger, enabled)
	logger.mu.Lock()
	entries := append([]recordedLog(nil), logger.entries...)
	logger.mu.Unlock()
	if len(entries) != 1 {
		t.Fatalf("logged %#v, want one warning", entries)
	}
	if entries[0].level != jw6_utils.Warn {
		t.Errorf("level = %v, want Warn", entries[0].level)
	}
	for _, want := range []string{"APP_DAV_INSECURE_BASIC_ENABLED", "plain HTTP", "cleartext"} {
		if !strings.Contains(entries[0].message, want) {
			t.Errorf("warning %q does not mention %q", entries[0].message, want)
		}
	}

	quiet := &recordingLogger{}
	logInsecureBasicWarning(quiet, &config.Config{})
	if len(quiet.entries) != 0 {
		t.Fatalf("logged %#v with the setting off", quiet.entries)
	}
}
