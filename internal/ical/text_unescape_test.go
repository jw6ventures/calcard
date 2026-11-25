package ical

import "testing"

// RFC 5545 §3.3.11: a TEXT value is unescaped in one left-to-right pass, so an
// escaped backslash never pairs with the character after it.
func TestUnescapeTextIsOnePass(t *testing.T) {
	tests := []struct {
		raw, want string
	}{
		{`C:\\new\\tab`, `C:\new\tab`},
		{`a\\,b`, `a\,b`},
		{`\\;`, `\;`},
		{`\\N`, `\N`},
		{`line one\nline two\NThree`, "line one\nline two\nThree"},
		{`a\,b\;c`, "a,b;c"},
		{`\\\n`, "\\\n"},
		{`unknown \x escape`, `unknown \x escape`},
		{`trailing \`, `trailing \`},
		{`plain`, `plain`},
	}
	for _, tt := range tests {
		if got := UnescapeText(tt.raw); got != tt.want {
			t.Errorf("UnescapeText(%q) = %q, want %q", tt.raw, got, tt.want)
		}
	}
}

// A VTIMEZONE's TZID property is TEXT (RFC 5545 §3.8.3.1), so the zone it
// defines is the unescaped value, the one TZID parameters name it by.
func TestTimezoneComponentsUnescapeTheTZIDProperty(t *testing.T) {
	timezones := TimezoneComponents(UnfoldLines("BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\n" +
		"TZID:Amsterdam\\, Berlin\\; Bern\r\nBEGIN:STANDARD\r\nDTSTART:16010101T030000\r\n" +
		"TZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nEND:VCALENDAR\r\n"))
	if len(timezones) != 1 || timezones[0].TZID != "Amsterdam, Berlin; Bern" {
		t.Fatalf("TimezoneComponents = %+v, want one zone named %q", timezones, "Amsterdam, Berlin; Bern")
	}
}
