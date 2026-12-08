package dav

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// storedLegacyRanges are the time ranges each stored legacy object is queried
// over: its start, a minute inside its first hour, later that day, 13 January,
// a minute ten minutes into 6 January, and an hour on 10 January.
var storedLegacyRanges = [][2]string{
	{"20260105T090000Z", "20260105T090001Z"}, {"20260105T093000Z", "20260105T094000Z"},
	{"20260105T120000Z", "20260105T130000Z"}, {"20260113T000000Z", "20260114T000000Z"},
	{"20260106T091000Z", "20260106T091100Z"}, {"20260110T093000Z", "20260110T094000Z"},
}

// storedLegacyReport runs a REPORT over calendar 1 and returns its body.
func storedLegacyReport(t *testing.T, h *DavServer, body string) string {
	t.Helper()
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1})))
	return rr.Body.String()
}

// storedLegacyReading is how the reports read a stored object: which of
// storedLegacyRanges it matches, and the FREEBUSY lines free-busy publishes
// for January 2026.
func storedLegacyReading(t *testing.T, h *DavServer) (matches []bool, freeBusy []string) {
	t.Helper()
	for _, r := range storedLegacyRanges {
		matches = append(matches, strings.Contains(storedLegacyReport(t, h, timeRangeQuery(r[0], r[1])), "legacy.ics"))
	}
	for _, line := range strings.Split(storedLegacyReport(t, h, freeBusyQuery("20260101T000000Z", "20260201T000000Z")), "\r\n") {
		if strings.HasPrefix(line, "FREEBUSY") {
			freeBusy = append(freeBusy, line)
		}
	}
	return matches, freeBusy
}

// Objects the store holds were accepted before a PUT was held to the RFC 5545
// §3.3.6 DURATION grammar and to §3.8.2.2's rule on a floating DTEND. Every
// reader goes on reading them as it did -- the expected readings are the ones
// the release before these checks gives -- and COPY or MOVE still carries
// them, while a PUT of the same body is now refused.
func TestStoredValuesAcceptedBeforeStricterChecksReadAsBefore(t *testing.T) {
	y, n := true, false
	tests := []struct {
		name     string
		lines    []string
		matches  []bool
		freeBusy []string
	}{
		{"DURATION:P1H", []string{"DTSTART:20260105T090000Z", "DURATION:P1H"},
			[]bool{y, y, n, n, n, n}, []string{"FREEBUSY:20260105T090000Z/20260105T100000Z"}},
		{"DURATION:PT", []string{"DTSTART:20260105T090000Z", "DURATION:PT"},
			[]bool{y, n, n, n, n, n}, nil},
		{"DURATION:P1W2D", []string{"DTSTART:20260105T090000Z", "DURATION:P1W2D"},
			[]bool{y, y, y, y, y, y}, []string{"FREEBUSY:20260105T090000Z/20260114T090000Z"}},
		{"DURATION:PT5S10M recurring", []string{"DTSTART:20260105T090000Z", "DURATION:PT5S10M", "RRULE:FREQ=DAILY;COUNT=2"},
			[]bool{y, n, n, n, y, n}, []string{"FREEBUSY:20260105T090000Z/20260105T091005Z", "FREEBUSY:20260106T090000Z/20260106T091005Z"}},
		{"RDATE period ending P2H", []string{"DTSTART:20260105T090000Z", "DURATION:PT1H", "RDATE;VALUE=PERIOD:20260110T090000Z/P2H"},
			[]bool{y, y, n, n, n, y}, []string{"FREEBUSY:20260105T090000Z/20260105T100000Z", "FREEBUSY:20260110T090000Z/20260110T110000Z"}},
		{"VALARM TRIGGER:-P1H", []string{"DTSTART:20260105T090000Z", "DURATION:PT1H",
			buildComponent("VALARM", "ACTION:DISPLAY", "TRIGGER:-P1H")},
			[]bool{y, y, n, n, n, n}, []string{"FREEBUSY:20260105T090000Z/20260105T100000Z"}},
		{"floating DTSTART, UTC DTEND", []string{"DTSTART:20260105T090000", "DTEND:20260105T100000Z"},
			[]bool{y, y, n, n, n, n}, []string{"FREEBUSY:20260105T090000Z/20260105T100000Z"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := buildCalendarObject(buildVEvent("legacy", tt.lines...))
			h, repo := writableCalendarServer()
			repo.events[repo.key(1, "legacy")] = &store.Event{CalendarID: 1, UID: "legacy", ResourceName: "legacy", ETag: "stored", RawICAL: raw}
			matches, freeBusy := storedLegacyReading(t, h)
			if !slices.Equal(matches, tt.matches) || !slices.Equal(freeBusy, tt.freeBusy) {
				t.Errorf("read as matching %v with free-busy %v, want %v with %v", matches, freeBusy, tt.matches, tt.freeBusy)
			}
			if _, fault := validateTransferredCalendarObject(raw, nil, nil); fault != nil {
				t.Errorf("COPY/MOVE refused the stored object: %+v", fault)
			}
			fresh, _ := writableCalendarServer()
			assertErrorConditions(t, putCalendarObject(t, fresh, "again.ics", raw), http.StatusForbidden, calQN("valid-calendar-data"))
		})
	}
}

// The REST API and the UI write back the lines of an object they did not
// change, so their validator spells a stored legacy duration in the grammar,
// keeping its length, where a DAV PUT, whose client wrote the whole body,
// is still refused (RFC 5545 §3.3.6).
func TestEditorAndAPIWritesSpellLegacyDurationsInTheGrammar(t *testing.T) {
	raw := buildCalendarObject(buildVEvent("legacy", "DTSTART:20260105T090000Z", "DURATION:P1H",
		"RDATE;VALUE=PERIOD:20260110T090000Z/P2H,20260111T090000Z/20260111T100000Z",
		buildComponent("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER;RELATED=END:-P1W2D")))
	want := buildCalendarObject(buildVEvent("legacy", "DTSTART:20260105T090000Z", "DURATION:PT1H",
		"RDATE;VALUE=PERIOD:20260110T090000Z/PT2H,20260111T090000Z/20260111T100000Z",
		buildComponent("VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER;RELATED=END:-P9D")))
	object, err := ValidateCalendarObject(raw, nil)
	if err != nil {
		t.Fatalf("ValidateCalendarObject: %v", err)
	}
	if object.Body != want {
		t.Errorf("stored\n%q\nwant\n%q", object.Body, want)
	}
	h, _ := writableCalendarServer()
	assertErrorConditions(t, putCalendarObject(t, h, "legacy.ics", raw), http.StatusForbidden, calQN("valid-calendar-data"))
}
