package dav

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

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

// A blank line inside a definition the server wrote is removed with the
// definition when that is replaced, so an object written back with one is
// stored as it is without, its other corrections made.
func TestBlankLinesInAReplacedDefinitionCancelNoCorrection(t *testing.T) {
	const from = "20250701T090000"
	for tzid, tt := range map[string]struct {
		to          string
		wantInstant time.Time
	}{
		"America/New_York":  {to: "20200101T090000", wantInstant: time.Date(2020, 1, 1, 14, 0, 0, 0, time.UTC)},
		"Africa/Casablanca": {to: "20300101T090000", wantInstant: time.Date(2030, 1, 1, 9, 0, 0, 0, time.UTC)},
	} {
		t.Run(tzid, func(t *testing.T) {
			requireHostZones(t, tzid)
			h, repo := writableCalendarServer()
			mustPutCalendarObject(t, h, "blanks.ics", buildCalendarObject(buildVEvent("blanks", "DTSTART;TZID="+tzid+":"+from)))
			served := storedEventByUID(repo, "blanks").RawICAL
			edited := strings.Replace(strings.ReplaceAll(served, from, tt.to), "END:VEVENT", "EXDATE;TZID=UTC:20260106T090000\r\nEND:VEVENT", 1)
			store := func(body string) string {
				t.Helper()
				if rr := putCalendarObject(t, h, "blanks.ics", body); rr.Code != http.StatusNoContent {
					t.Fatalf("PUT = %d: %s", rr.Code, rr.Body.String())
				}
				return storedEventByUID(repo, "blanks").RawICAL
			}
			want := store(edited)
			if got := readsAt(t, clientReading(want)); !got.Equal(tt.wantInstant) {
				t.Fatalf("without blank lines, a client reads the event at %s, want %s", got, tt.wantInstant)
			}
			if !strings.Contains(want, "EXDATE:20260106T090000Z\r\n") {
				t.Fatalf("without blank lines, stored without its UTC form:\n%s", want)
			}
			zone := "TZID:" + tzid + "\r\n"
			for name, body := range map[string]string{
				"one in the definition": strings.Replace(edited, zone, zone+"\r\n", 1),
				"around the definition": strings.NewReplacer("BEGIN:VTIMEZONE\r\n", "\r\nBEGIN:VTIMEZONE\r\n\r\n", "END:VTIMEZONE\r\n", "\r\nEND:VTIMEZONE\r\n\r\n").Replace(edited),
				// Line breaks after the object are kept, so none is added there.
				"every line double-spaced": strings.TrimSuffix(strings.ReplaceAll(edited, "\r\n", "\r\n\r\n"), "\r\n"),
			} {
				if got := store(body); got != want {
					t.Errorf("%s: stored\n%q\nwant\n%q", name, got, want)
				}
			}
		})
	}
}

// A blank line removed with the definition around it is counted once, so the
// completed object keeps to the size limit.
func TestBlankLinesInAReplacedDefinitionAreCountedOnceTowardsTheLimit(t *testing.T) {
	stored := storedWithHostDefinition(t)
	zone := "TZID:Europe/Berlin\r\n"
	raw := strings.Replace(stored, zone, zone+strings.Repeat("\r\n", 100), 1)
	root, err := parseICalendarObject(raw)
	if err != nil {
		t.Fatal(err)
	}
	complete := func(limit int64) string {
		return completeCalendarObject(raw, ical.UnfoldLines(raw), root, ical.RecurrenceUntilSentinel, time.Now(), longerDefinition, limit)
	}
	replaced := complete(maxDAVBodyBytes)
	if !strings.Contains(replaced, "X-LONGER") || strings.Contains(replaced, "\r\n\r\n") {
		t.Fatalf("definition not replaced:\n%s", replaced)
	}
	if got := complete(int64(len(replaced))); got != replaced {
		t.Errorf("at the limit, stored\n%q\nwant\n%q", got, replaced)
	}
	if got := complete(int64(len(replaced)) - 1); got != stored {
		t.Errorf("one octet under it, stored\n%q\nwant the definition kept, less its blank lines\n%q", got, stored)
	}
}

// longerDefinition is ical.VTimezone's definition with a line added, which no
// removed blank line makes room for.
func longerDefinition(tzid string, first, last time.Time) (string, bool) {
	definition, ok := ical.VTimezone(tzid, first, last)
	return strings.Replace(definition, "END:VTIMEZONE", "X-LONGER:"+strings.Repeat("x", 40)+"\r\nEND:VTIMEZONE", 1), ok
}

// The REST API and the UI write back the lines of an object they did not
// change, so their validator splits a stored list mixing dates and date-times
// into one of each, read as the one was.
func TestEditorAndAPIWritesSplitStoredMixedDateLists(t *testing.T) {
	for name, tt := range map[string]struct{ mixed, split []string }{
		"EXDATE": {[]string{"EXDATE:20260106,20260107T090000Z,20260108"}, []string{"EXDATE:20260106,20260108", "EXDATE:20260107T090000Z"}},
		"RDATE":  {[]string{"RDATE;X-A=1:20260120T090000Z,20260121"}, []string{"RDATE;X-A=1:20260121", "RDATE;X-A=1:20260120T090000Z"}},
		"folded": {[]string{"EXDATE:20260106,2026\r\n 0107T090000Z"}, []string{"EXDATE:20260106", "EXDATE:20260107T090000Z"}},
	} {
		t.Run(name, func(t *testing.T) {
			series := []string{"DTSTART:20260105T090000Z", "RRULE:FREQ=DAILY;COUNT=5"}
			raw := buildCalendarObject(buildVEvent("mixed", append(series[:2:2], tt.mixed...)...))
			want := buildCalendarObject(buildVEvent("mixed", append(series[:2:2], tt.split...)...))
			object, err := ValidateCalendarObject(raw, nil)
			if err != nil {
				t.Fatalf("ValidateCalendarObject: %v", err)
			}
			if object.Body != want {
				t.Errorf("stored\n%q\nwant\n%q", object.Body, want)
			}
			before, err := analyzeICalendar(raw)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(object.Metadata, before.Metadata) {
				t.Errorf("metadata = %+v, want what the mixed list was read as, %+v", object.Metadata, before.Metadata)
			}
		})
	}
}
