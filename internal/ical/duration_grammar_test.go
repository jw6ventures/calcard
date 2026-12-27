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
		want  Duration
		ok    bool
	}{
		{"+P1D", Duration{Days: 1}, true},
		{"-P1W", Duration{Days: -7}, true},
		{"P1DT2H", Duration{Days: 1, Time: 2 * time.Hour}, true},
		{"-P1DT2H", Duration{Days: -1, Time: -2 * time.Hour}, true},
		{"PT24H", Duration{Time: 24 * time.Hour}, true},
		{"PT36H", Duration{Time: 36 * time.Hour}, true},
		{"PT0S", Duration{}, true},
		{"pt1h", Duration{Time: time.Hour}, true},
		{"P15DT5H0M20S", Duration{Days: 15, Time: 5*time.Hour + 20*time.Second}, true},
		{"PT1M30S", Duration{Time: 90 * time.Second}, true},
		{"P1H", Duration{}, false},
		{"PT", Duration{}, false},
		{"P1DT", Duration{}, false},
		{"PT1D", Duration{}, false},
		{"P1W2D", Duration{}, false},
		{"P1WT1H", Duration{}, false},
		{"PT1H1H", Duration{}, false},
		{"P1D2D", Duration{}, false},
		{"PT5S10M", Duration{}, false},
		{"P1M", Duration{}, false},
		{"P1Y", Duration{}, false},
		{"PT1HM", Duration{}, false},
		{"P9999999999999W", Duration{}, false},
		{"PT9223372036854775807S", Duration{}, false},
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
	if got, ok := parseStrictDuration("PT1H30S"); !ok || got != ExactDuration(time.Hour+30*time.Second) {
		t.Fatalf("parseStrictDuration(PT1H30S) = (%v, %v), want (1h0m30s, true)", got, ok)
	}
}

// Objects were stored while durations outside the grammar were accepted, so
// ParseDuration, which every reader of stored data goes through, keeps
// reading them as it did: a unit in any order and on either side of the T.
func TestParseDurationReadsStoredValuesAsBefore(t *testing.T) {
	tests := []struct {
		input string
		want  Duration
	}{
		{"P1H", Duration{Time: time.Hour}},
		{"P24H", Duration{Time: 24 * time.Hour}},
		{"P2H1D", Duration{Days: 1, Time: 2 * time.Hour}},
		{"PT", Duration{}},
		{"P1DT", Duration{Days: 1}},
		{"PT1D", Duration{Days: 1}},
		{"P1W2D", Duration{Days: 9}},
		{"PT1H1H", Duration{Time: 2 * time.Hour}},
		{"PT5S10M", Duration{Time: 10*time.Minute + 5*time.Second}},
	}
	for _, tt := range tests {
		if got, ok := ParseDuration(tt.input); !ok || got != tt.want {
			t.Errorf("ParseDuration(%q) = (%v, %v), want (%v, true)", tt.input, got, ok, tt.want)
		}
	}
}

// A stored value whose length time.Duration cannot hold is not read, however
// its units are split.
func TestParseDurationRefusesALengthItCannotHold(t *testing.T) {
	for _, value := range []string{"P9999999999999W", "P106751DT86400000H", "PT9223372036854775807S", "P1D9223372036854775807D"} {
		if got, ok := ParseDuration(value); ok {
			t.Errorf("ParseDuration(%q) = (%+v, true), want it refused", value, got)
		}
	}
}

// FormatDuration spells a duration in the RFC 5545 §3.3.6 grammar, keeping its
// nominal and its exact part: whole weeks only of days alone, and hours never
// as a day.
func TestFormatDurationSpellsTheGrammar(t *testing.T) {
	tests := map[Duration]string{
		{}:                         "PT0S",
		{Time: time.Hour}:          "PT1H",
		{Time: -time.Hour}:         "-PT1H",
		{Time: 24 * time.Hour}:     "PT24H",
		{Time: 7 * 24 * time.Hour}: "PT168H",
		{Days: 7}:                  "P1W",
		{Days: 9}:                  "P9D",
		{Days: 7, Time: time.Hour}: "P7DT1H",
		{Days: 1, Time: 2*time.Hour + 5*time.Second}: "P1DT2H0M5S",
		{Time: 10*time.Minute + 5*time.Second}:       "PT10M5S",
		{Days: -14}:                                  "-P2W",
		{Days: 1, Time: 30 * time.Minute}:            "P1DT30M",
	}
	for duration, want := range tests {
		got := FormatDuration(duration)
		if got != want {
			t.Errorf("FormatDuration(%+v) = %q, want %q", duration, got, want)
		}
		if read, ok := parseStrictDuration(got); !ok || read != duration {
			t.Errorf("FormatDuration(%+v) = %q reads back as (%+v, %v)", duration, got, read, ok)
		}
	}
}
