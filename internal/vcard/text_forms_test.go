package vcard

import "testing"

// RFC 6350 Section 3.4: \n and \N both escape a line break, and escapes are
// read left to right, so an escaped backslash before an n is not a line break.
func TestUnescapeTextReadsEscapesLeftToRight(t *testing.T) {
	tests := map[string]string{
		`Doe\, John\NJr`:      "Doe, John\nJr",
		`a\nb`:                "a\nb",
		`a\\nb`:               `a\nb`,
		`a\\\nb`:              "a\\\nb",
		`semi\;colon`:         "semi;colon",
		`unknown \x kept`:     `unknown x kept`,
		`trailing backslash\`: `trailing backslash\`,
	}
	for in, want := range tests {
		if got := UnescapeText(in); got != want {
			t.Errorf("UnescapeText(%q) = %q, want %q", in, got, want)
		}
	}
}

// RFC 6350 Section 6.7.6: UID is any text or URI, kept as written apart from
// the white space around it; UIDs differing only in case are different.
func TestUIDForms(t *testing.T) {
	tests := map[string]string{
		"UID:urn:uuid:f81d4fae-7dec-11d0-a765-00a0c91e6bf6":           "urn:uuid:f81d4fae-7dec-11d0-a765-00a0c91e6bf6",
		"UID;VALUE=uri:urn:uuid:f81d4fae-7dec-11d0-a765-00a0c91e6bf6": "urn:uuid:f81d4fae-7dec-11d0-a765-00a0c91e6bf6",
		"UID:ABC":   "ABC",
		"UID:abc":   "abc",
		"UID: abc ": "abc",
	}
	for line, want := range tests {
		card := "BEGIN:VCARD\r\nVERSION:4.0\r\n" + line + "\r\nFN:x\r\nEND:VCARD\r\n"
		if got := UID(card); got != want {
			t.Errorf("UID(%q) = %q, want %q", line, got, want)
		}
		if err := Validate(card, true); err != nil {
			t.Errorf("Validate(%q) = %v", line, err)
		}
	}
}
