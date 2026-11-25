package ui

import (
	"slices"
	"testing"
)

// RFC 5545 §3.3.11: an escaped backslash is one backslash, never the start of
// an escape with the character after it, so a Windows path in a description
// reads back as written.
func TestCalendarEventTextIsUnescapedInOnePass(t *testing.T) {
	event := parseCalendarEventComponent([]string{
		`SUMMARY:C:\\new`,
		`DESCRIPTION:path C:\\new\\tab\nnext`,
		`LOCATION:a\\,b`,
	}, nil)
	if event.Summary != `C:\new` {
		t.Errorf("Summary = %q, want %q", event.Summary, `C:\new`)
	}
	if want := "path C:\\new\\tab\nnext"; event.Description != want {
		t.Errorf("Description = %q, want %q", event.Description, want)
	}
	if event.Location != `a\,b` {
		t.Errorf("Location = %q, want %q", event.Location, `a\,b`)
	}
	if got, want := splitICalTextList(`C:\\new,b\,c`), []string{`C:\new`, "b,c"}; !slices.Equal(got, want) {
		t.Errorf("splitICalTextList = %q, want %q", got, want)
	}
}
