package dav

import (
	"strings"
	"testing"
)

// RFC 5545 §3.1's grammar has no empty content line, so an object holding one
// is stored without it, rather than refused or handed on to every other
// client as invalid data, and the ETag is withheld (RFC 4791 §5.3.4).
func TestBlankLinesAreDroppedOnStore(t *testing.T) {
	for _, newline := range []string{"\r\n", "\n"} {
		want := strings.ReplaceAll(buildCalendarObject(buildVEvent("blank", "SUMMARY:One", "LOCATION:Two")), "\r\n", newline)
		raw := strings.Replace(want, "SUMMARY:One"+newline, "SUMMARY:One"+newline+newline+newline, 1)
		h, repo := writableCalendarServer()
		rr := mustPutCalendarObject(t, h, "blank.ics", raw)
		if rr.Header().Get("ETag") != "" {
			t.Errorf("PUT returned an ETag for an object stored without its blank lines")
		}
		if stored := repo.events[repo.key(1, "blank")]; stored == nil || stored.RawICAL != want {
			t.Fatalf("stored %+v, want %q", stored, want)
		}
	}
}

// Line breaks after END:VCALENDAR are outside the object, so a body ending in
// more than one is stored as sent with its strong ETag (RFC 4791 §5.3.4).
func TestBlankLinesAfterTheObjectAreStoredAsSent(t *testing.T) {
	object := buildCalendarObject(buildVEvent("trailing"))
	for name, body := range map[string]string{"CRLF": object + "\r\n", "two CRLF": object + "\r\n\r\n", "LF": object + "\n"} {
		t.Run(name, func(t *testing.T) {
			h, repo := writableCalendarServer()
			rr := mustPutCalendarObject(t, h, "trailing.ics", body)
			assertStoredVerbatim(t, rr, repo, "trailing", body)
		})
	}
}
