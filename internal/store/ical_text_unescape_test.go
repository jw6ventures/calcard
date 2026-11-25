package store

import "testing"

// RFC 5545 §3.3.11: the indexed text columns decode an escaped backslash as
// one backslash, never as the start of a "\n" escape.
func TestParseICalFieldsUnescapesTextInOnePass(t *testing.T) {
	summary, description, location, _, _, _ := parseICalFields("BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\n" +
		"SUMMARY:C:\\\\new\r\nDESCRIPTION:path C:\\\\new\\\\tab\r\nLOCATION:a\\\\,b\r\n" +
		"DTSTART:20231225T140000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	for _, tt := range []struct {
		name string
		got  *string
		want string
	}{
		{"summary", summary, `C:\new`},
		{"description", description, `path C:\new\tab`},
		{"location", location, `a\,b`},
	} {
		if tt.got == nil || *tt.got != tt.want {
			t.Errorf("%s = %v, want %q", tt.name, tt.got, tt.want)
		}
	}
}
