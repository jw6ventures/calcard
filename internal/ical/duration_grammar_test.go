package ical

import (
	"testing"
	"time"
)

// RFC 5545 §3.3.6: a duration is P followed by days with an optional time,
// a time alone, or weeks alone; a time is T followed by hours, minutes and
// seconds in that order. Anything else is not a DURATION.
func TestStrictDurationFollowsTheGrammar(t *testing.T) {
	tests := []struct {
		input string
		want  time.Duration
		ok    bool
	}{
		{"+P1D", 24 * time.Hour, true},
		{"-P1W", -7 * 24 * time.Hour, true},
		{"P1DT2H", 26 * time.Hour, true},
		{"PT0S", 0, true},
		{"pt1h", time.Hour, true},
		{"P15DT5H0M20S", 15*24*time.Hour + 5*time.Hour + 20*time.Second, true},
		{"PT1M30S", 90 * time.Second, true},
		{"P1H", 0, false},
		{"PT", 0, false},
		{"P1DT", 0, false},
		{"PT1D", 0, false},
		{"P1W2D", 0, false},
		{"P1WT1H", 0, false},
		{"PT1H1H", 0, false},
		{"P1D2D", 0, false},
		{"PT5S10M", 0, false},
		{"P1M", 0, false},
		{"P1Y", 0, false},
		{"PT1HM", 0, false},
		{"P9999999999999W", 0, false},
		{"PT9223372036854775807S", 0, false},
	}
	for _, tt := range tests {
		got, ok := parseStrictDuration(tt.input)
		if ok != tt.ok || got != tt.want {
			t.Errorf("parseStrictDuration(%q) = (%v, %v), want (%v, %v)", tt.input, got, ok, tt.want, tt.ok)
		}
		if ValidDuration(tt.input) != tt.ok {
			t.Errorf("ValidDuration(%q) = %v, want %v", tt.input, !tt.ok, tt.ok)
		}
	}
}

// Deliberate leniency within RFC 5545 §3.3.6: the grammar reaches seconds
// only through minutes, so PT1H30S is not a dur-time, but generators write it
// and its meaning is unambiguous, so hours followed by seconds is read.
func TestStrictDurationReadsHoursThenSeconds(t *testing.T) {
	if got, ok := parseStrictDuration("PT1H30S"); !ok || got != time.Hour+30*time.Second {
		t.Fatalf("parseStrictDuration(PT1H30S) = (%v, %v), want (1h0m30s, true)", got, ok)
	}
}

// Objects were stored while durations outside the grammar were accepted, so
// ParseDuration, which every reader of stored data goes through, keeps
// reading them as it did: a unit in any order and on either side of the T.
func TestParseDurationReadsStoredValuesAsBefore(t *testing.T) {
	tests := []struct {
		input string
		want  time.Duration
	}{
		{"P1H", time.Hour},
		{"PT", 0},
		{"P1DT", 24 * time.Hour},
		{"PT1D", 24 * time.Hour},
		{"P1W2D", 9 * 24 * time.Hour},
		{"PT1H1H", 2 * time.Hour},
		{"PT5S10M", 10*time.Minute + 5*time.Second},
	}
	for _, tt := range tests {
		if got, ok := ParseDuration(tt.input); !ok || got != tt.want {
			t.Errorf("ParseDuration(%q) = (%v, %v), want (%v, true)", tt.input, got, ok, tt.want)
		}
	}
}

// FormatDuration spells a length in the RFC 5545 §3.3.6 grammar: whole weeks
// as weeks, otherwise days and a time.
func TestFormatDurationSpellsTheGrammar(t *testing.T) {
	tests := map[time.Duration]string{
		0:                              "PT0S",
		time.Hour:                      "PT1H",
		-time.Hour:                     "-PT1H",
		7 * 24 * time.Hour:             "P1W",
		9 * 24 * time.Hour:             "P9D",
		26*time.Hour + 5*time.Second:   "P1DT2H0M5S",
		10*time.Minute + 5*time.Second: "PT10M5S",
		-(14 * 24 * time.Hour):         "-P2W",
		24*time.Hour + 30*time.Minute:  "P1DT30M",
	}
	for length, want := range tests {
		got := FormatDuration(length)
		if got != want {
			t.Errorf("FormatDuration(%v) = %q, want %q", length, got, want)
		}
		if read, ok := parseStrictDuration(got); !ok || read != length {
			t.Errorf("FormatDuration(%v) = %q reads back as (%v, %v)", length, got, read, ok)
		}
	}
}
