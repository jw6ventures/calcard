package dav

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/ical"
)

// A one-day event whose DTEND is its DTSTART's date and carries a TZID needs
// two corrections to one line -- the TZID dropped and the date moved to the
// day after -- which are stored as one DTEND, in a body a client can write
// back.
func TestOneDayDateEndCarryingATZIDIsStoredOnce(t *testing.T) {
	longParameter := `X-NOTE="` + strings.Repeat("n", 80) + `"`
	foldedEnd := func(line string) string { return strings.TrimSuffix(foldedLine(line, "\r\n"), "\r\n") }
	tests := []struct {
		name          string
		before, after []string
	}{
		{name: "on DTEND only",
			before: []string{"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE;TZID=Europe/Berlin:20260105"},
			after:  []string{"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260106"}},
		{name: "on DTSTART only",
			before: []string{"DTSTART;VALUE=DATE;TZID=Europe/Berlin:20260105", "DTEND;VALUE=DATE:20260105"},
			after:  []string{"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260106"}},
		{name: "on DTSTART only, west of UTC",
			before: []string{"DTSTART;VALUE=DATE;TZID=America/New_York:20260105", "DTEND;VALUE=DATE:20260105"},
			after:  []string{"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260106"}},
		{name: "on both",
			before: []string{"DTSTART;VALUE=DATE;TZID=Europe/Berlin:20260105", "DTEND;VALUE=DATE;TZID=Europe/Berlin:20260105"},
			after:  []string{"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260106"}},
		{name: "naming UTC",
			before: []string{"DTSTART;VALUE=DATE;TZID=UTC:20260105", "DTEND;TZID=UTC;VALUE=DATE:20260105"},
			after:  []string{"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260106"}},
		{name: "repeated, beside another parameter",
			before: []string{"DTSTART;VALUE=DATE:20260105", `DTEND;TZID="Custom; Zone";X-A=1;TZID="Custom; Zone":20260105`},
			after:  []string{"DTSTART;VALUE=DATE:20260105", "DTEND;X-A=1:20260106"}},
		{name: "folded",
			before: []string{"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE;TZID=Euro\r\n pe/Berlin:2026\r\n 0105"},
			after:  []string{"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260106"}},
		{name: "on a line still long without it",
			before: []string{"DTSTART;VALUE=DATE:20260105", foldedEnd("DTEND;TZID=Europe/Berlin;" + longParameter + ":20260105")},
			after:  []string{"DTSTART;VALUE=DATE:20260105", foldedEnd("DTEND;" + longParameter + ":20260106")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := buildCalendarObject(buildVEvent("one-day-tzid", tt.before...))
			want := buildCalendarObject(buildVEvent("one-day-tzid", tt.after...))
			h, repo := writableCalendarServer()
			if rr := mustPutCalendarObject(t, h, "one-day-tzid.ics", raw); rr.Header().Get("ETag") != "" {
				t.Error("PUT returned an ETag for an object it rewrote")
			}
			stored := storedEventByUID(repo, "one-day-tzid")
			if stored == nil || stored.RawICAL != want {
				t.Fatalf("stored %+v, want\n%q", stored, want)
			}
			rr := putCalendarObject(t, h, "one-day-tzid.ics", stored.RawICAL)
			if rr.Code != http.StatusNoContent {
				t.Fatalf("writing the stored body back = %d: %s", rr.Code, rr.Body.String())
			}
			if again := storedEventByUID(repo, "one-day-tzid"); again.RawICAL != want {
				t.Errorf("writing the stored body back changed it to\n%q\nwant\n%q", again.RawICAL, want)
			}
		})
	}
}

// Octets ahead of BEGIN:VCALENDAR that every reader skips are not part of the
// object, so a body is stored as it is without them, whichever corrections it
// needs.
func TestOctetsAheadOfTheObjectMoveNoEdit(t *testing.T) {
	requireHostZones(t, "Europe/Berlin")
	bodies := map[string]string{
		"nothing to correct": buildCalendarObject(buildVEvent("prefixed", "DESCRIPTION:Notes", "SUMMARY:Dentist")),
		"blank line":         buildCalendarObject(buildVEvent("prefixed", "DESCRIPTION:Notes", "", "SUMMARY:Dentist")),
		"every correction": "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:prefixed\r\nLAST-MODIFIED:20260101T000000Z\r\n" +
			"SUMMARY:Dentist\r\n\r\nDTSTART;VALUE=DATE;TZID=Europe/Berlin:20260105\r\nDTEND;VALUE=DATE;TZID=Europe/Berlin:20260105\r\n" +
			"RDATE;TZID=UTC:20260107T090000\r\nX-NOTE:kept\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
		"host zone": buildCalendarObject(buildVEvent("prefixed", "SUMMARY:Dentist",
			"DTSTART;TZID=Europe/Berlin:20260105T090000", "DTEND;TZID=Europe/Berlin:20260105T100000")),
	}
	prefixes := []string{"\r\n", "\n", " \r\n", ical.ByteOrderMark + "\r\n", "\r\n\r\n"}
	stored := func(t *testing.T, body string) string {
		t.Helper()
		h, repo := writableCalendarServer()
		mustPutCalendarObject(t, h, "prefixed.ics", body)
		event := storedEventByUID(repo, "prefixed")
		if event == nil {
			t.Fatal("nothing stored")
		}
		return event.RawICAL
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			want := stored(t, body)
			for _, prefix := range prefixes {
				if got := stored(t, prefix+body); got != want {
					t.Errorf("after %q, stored\n%q\nwant\n%q", prefix, got, want)
				}
			}
		})
	}
}

// RFC 5545 §3.8.5.1 and §3.8.5.2 give a whole EXDATE or RDATE one value type,
// so a list holding both dates and date-times is refused, and the resource it
// would have replaced is kept.
func TestListsMixingDatesAndDateTimesAreRefused(t *testing.T) {
	for _, property := range []string{
		"EXDATE;TZID=UTC:20260106,20260107T090000",
		"RDATE;TZID=UTC:20260106,20260107T090000",
		"EXDATE;TZID=UTC:20260107T090000, 20260106",
		"EXDATE;TZID=Europe/Berlin:20260106,20260107T090000",
		"RDATE;TZID=Europe/Berlin:20260106,20260107T090000",
		"EXDATE:20260106,20260107T090000Z",
		"RDATE:20260106,20260107T090000Z",
	} {
		t.Run(property, func(t *testing.T) {
			h, repo := writableCalendarServer()
			existing := buildCalendarObject(buildVEvent("mixed", "DTSTART:20260105T090000Z", "RRULE:FREQ=DAILY;COUNT=5"))
			mustPutCalendarObject(t, h, "mixed.ics", existing)
			mixed := buildCalendarObject(buildVEvent("mixed", "DTSTART:20260105T090000Z", "RRULE:FREQ=DAILY;COUNT=5", property))
			rr := putCalendarObject(t, h, "mixed.ics", mixed)
			if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "valid-calendar-data") {
				t.Errorf("PUT = %d, want valid-calendar-data refused: %s", rr.Code, rr.Body.String())
			}
			if stored := storedEventByUID(repo, "mixed"); stored == nil || stored.RawICAL != existing {
				t.Errorf("stored %+v after the refusal, want the object unchanged\n%q", stored, existing)
			}
		})
	}
}

// An object stored before mixed lists were refused stays copyable and
// movable.
func TestStoredListMixingDatesAndDateTimesIsTransferable(t *testing.T) {
	raw := buildCalendarObject(buildVEvent("mixed", "DTSTART:20260105T090000Z", "RRULE:FREQ=DAILY;COUNT=5", "EXDATE:20260106,20260107T090000Z"))
	validated, fault := validateCalendarObjectReadAs(raw, nil, readTransferred, nil)
	if fault != nil {
		t.Fatalf("refused: %+v", fault)
	}
	if validated.Body != raw {
		t.Errorf("transferred as\n%q\nwant\n%q", validated.Body, raw)
	}
}

func TestApplyBodyEditsRefusesOverlappingEdits(t *testing.T) {
	const raw = "0123456789"
	tests := []struct {
		name  string
		edits []bodyEdit
		want  string
		ok    bool
	}{
		{name: "none", want: raw, ok: true},
		{name: "adjacent, out of order", edits: []bodyEdit{{start: 4, end: 6, text: "b"}, {start: 2, end: 4, text: "a"}}, want: "01ab6789", ok: true},
		{name: "insertions where a removal starts", edits: []bodyEdit{{start: 2, end: 4}, {start: 2, end: 2, text: "a"}, {start: 2, end: 2, text: "b"}}, want: "01ab456789", ok: true},
		{name: "insertion ahead of a replacement", edits: []bodyEdit{{start: 2, end: 2, text: "a"}, {start: 2, end: 4, text: "b"}}, want: "01ab456789", ok: true},
		{name: "insertion where a removal ends", edits: []bodyEdit{{start: 2, end: 4}, {start: 4, end: 4, text: "a"}}, want: "01a456789", ok: true},
		{name: "one span replaced twice", edits: []bodyEdit{{start: 2, end: 4, text: "a"}, {start: 2, end: 4, text: "b"}}},
		{name: "replaced twice around an insertion", edits: []bodyEdit{{start: 2, end: 4, text: "a"}, {start: 2, end: 2, text: "i"}, {start: 2, end: 4, text: "b"}}},
		{name: "partial overlap", edits: []bodyEdit{{start: 2, end: 5, text: "a"}, {start: 4, end: 6, text: "b"}}},
		{name: "insertion inside a removal", edits: []bodyEdit{{start: 2, end: 5}, {start: 3, end: 3, text: "a"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := applyBodyEdits(raw, slices.Clone(tt.edits))
			if got != tt.want || ok != tt.ok {
				t.Errorf("applyBodyEdits = %q, %v; want %q, %v", got, ok, tt.want, tt.ok)
			}
		})
	}
}

// The validation, the PostgreSQL row and the body read back agree on each
// corrected object, and a refused one leaves the row as it was.
func TestPostgres_ConflictingCalendarObjectEdits(t *testing.T) {
	h, _, user, calendars := postgresCalendarServer(t, 1)
	target := fmt.Sprintf("/dav/calendars/%d/edited.ics", calendars[0].ID)
	put := func(body string) *httptest.ResponseRecorder {
		return requestAsUser(h, user, http.MethodPut, target, body, nil)
	}
	assertServed := func(want string) {
		t.Helper()
		if rr := requestAsUser(h, user, http.MethodGet, target, "", nil); rr.Code != http.StatusOK || rr.Body.String() != want {
			t.Fatalf("GET = %d\n%q\nwant\n%q", rr.Code, rr.Body.String(), want)
		}
	}
	want := buildCalendarObject(buildVEvent("edited", "DESCRIPTION:Notes", "SUMMARY:Dentist",
		"DTSTART;VALUE=DATE:20260105", "DTEND;VALUE=DATE:20260106"))
	raw := "\r\n" + buildCalendarObject(buildVEvent("edited", "DESCRIPTION:Notes", "", "SUMMARY:Dentist",
		"DTSTART;VALUE=DATE;TZID=Europe/Berlin:20260105", "DTEND;VALUE=DATE;TZID=Europe/Berlin:20260105"))
	if rr := put(raw); rr.Code != http.StatusCreated {
		t.Fatalf("PUT = %d: %s", rr.Code, rr.Body.String())
	}
	assertServed(want)
	if rr := put(want); rr.Code != http.StatusNoContent {
		t.Fatalf("writing the served body back = %d: %s", rr.Code, rr.Body.String())
	}
	assertServed(want)
	for _, name := range []string{"EXDATE", "RDATE"} {
		mixed := buildCalendarObject(buildVEvent("edited", "DTSTART:20260105T090000Z", "RRULE:FREQ=DAILY;COUNT=5",
			name+";TZID=UTC:20260106,20260107T090000"))
		if rr := put(mixed); rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "valid-calendar-data") {
			t.Errorf("PUT of a mixed %s = %d, want 403 valid-calendar-data: %s", name, rr.Code, rr.Body.String())
		}
		assertServed(want)
	}
}
