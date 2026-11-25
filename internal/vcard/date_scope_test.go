package vcard

import (
	"testing"
	"time"
)

// RFC 6350 Section 5.8: a property whose CALSCALE the reader does not
// understand is ignored, so a Chinese-calendar date is not read as Gregorian.
func TestParseDatePropertyIgnoresAnUnknownCalendarScale(t *testing.T) {
	for raw, wantOK := range map[string]bool{
		"BDAY;CALSCALE=x-chinese:20200101":   false,
		"BDAY;CALSCALE=gregorian:20200101":   true,
		"BDAY;CALSCALE=GREGORIAN:20200101":   true,
		`BDAY;CALSCALE="gregorian":20200101`: true,
		"BDAY:20200101":                      true,
	} {
		line, _ := ParseLine(raw)
		if _, ok := ParseDateProperty(line); ok != wantOK {
			t.Errorf("%s: ok = %v, want %v", raw, ok, wantOK)
		}
	}
}

// Reduced-accuracy forms that name no complete month and day give no
// birthday; a year of 0000 is a year-less date.
func TestParseDatePropertyReducedAccuracy(t *testing.T) {
	for _, raw := range []string{"BDAY:1985-04", "BDAY:--04", "BDAY:---12", "BDAY:T1022", "BDAY:1985"} {
		line, _ := ParseLine(raw)
		if got, ok := ParseDateProperty(line); ok {
			t.Errorf("%s = %#v, want refusal", raw, got)
		}
	}
	line, _ := ParseLine("BDAY:0000-04-12")
	got, ok := ParseDateProperty(line)
	if want := (Date{Month: time.April, Day: 12}); !ok || got != want {
		t.Errorf("BDAY:0000-04-12 = %#v, %v; want %#v", got, ok, want)
	}
}
