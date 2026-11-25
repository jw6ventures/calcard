package dav

import (
	"slices"
	"testing"
)

// RFC 5545 §3.3.11: "\\" is one backslash, so the indexed description and a
// CALDAV:text-match both read "C:\\new" as the path C:\new, not as "C:\" and
// a line break.
func TestEscapedBackslashIsNotReadAsAnEscape(t *testing.T) {
	body := buildCalendarObject(buildVEvent("windows-path", `DESCRIPTION:path C:\\new\\tab`, `SUMMARY:a\\,b`))
	validated, err := ValidateCalendarObject(body, nil)
	if err != nil {
		t.Fatalf("ValidateCalendarObject: %v", err)
	}
	if got := validated.Metadata.Description; got == nil || *got != `path C:\new\tab` {
		t.Errorf("Description = %v, want %q", got, `path C:\new\tab`)
	}
	if got := validated.Metadata.Summary; got == nil || *got != `a\,b` {
		t.Errorf("Summary = %v, want %q", got, `a\,b`)
	}

	h, _ := writableCalendarServer()
	mustPutCalendarObject(t, h, "windows-path.ics", body)
	want := []string{"/dav/calendars/1/windows-path.ics"}
	if got := calendarQueryMatches(t, h, textMatchFilter("DESCRIPTION", `C:\new`)); !slices.Equal(got, want) {
		t.Errorf(`text-match "C:\new" matched %v, want %v`, got, want)
	}
	if got := calendarQueryMatches(t, h, textMatchFilter("SUMMARY", `a\,b`)); !slices.Equal(got, want) {
		t.Errorf(`text-match "a\,b" matched %v, want %v`, got, want)
	}
}
