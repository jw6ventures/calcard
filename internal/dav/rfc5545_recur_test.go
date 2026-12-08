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

// freeBusyPeriods runs a free-busy-query over calendar 1 for [start, end) and
// returns the FREEBUSY values it published.
func freeBusyPeriods(t *testing.T, h *DavServer, start, end string) []string {
	t.Helper()
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(freeBusyQuery(start, end)))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("free-busy-query = %d, want 200; body: %s", rr.Code, rr.Body.String())
	}
	var periods []string
	for _, line := range strings.Split(rr.Body.String(), "\r\n") {
		if _, value, ok := strings.Cut(line, ":"); ok && strings.HasPrefix(line, "FREEBUSY") {
			periods = append(periods, strings.Split(value, ",")...)
		}
	}
	return periods
}

// RFC 5545 §3.3.10: BYSECOND, BYMINUTE and BYHOUR "MUST be ignored" on a rule
// whose DTSTART is a DATE, so the rule below names one all-day instance on
// each of three days.
func TestTimeRulePartsOnADateSeriesAreIgnored(t *testing.T) {
	h, _ := writableCalendarServer()
	mustPutCalendarObject(t, h, "date-series.ics", buildCalendarObject(buildVEvent("date-series",
		"DTSTART;VALUE=DATE:20260105", "RRULE:FREQ=DAILY;COUNT=3;BYHOUR=9,17;BYMINUTE=30")))
	want := []string{"/dav/calendars/1/date-series.ics"}
	for _, day := range []string{"20260105", "20260106", "20260107"} {
		if got := calendarQueryMatches(t, h, timeRangeFilter(day+"T120000Z", day+"T130000Z")); !slices.Equal(got, want) {
			t.Errorf("all-day instance on %s matched %v, want %v", day, got, want)
		}
	}
	if got := calendarQueryMatches(t, h, timeRangeFilter("20260108T000000Z", "20260110T000000Z")); len(got) != 0 {
		t.Errorf("COUNT=3 reached past 7 January: %v", got)
	}
	// The three adjacent days are published as the one busy period they make.
	want = []string{"20260105T000000Z/20260108T000000Z"}
	if got := freeBusyPeriods(t, h, "20260101T000000Z", "20260131T000000Z"); !slices.Equal(got, want) {
		t.Errorf("free-busy published %v, want %v", got, want)
	}
}

// Deliberate leniency within RFC 5545 §3.3.10, whose grammar has no empty rule
// part: a trailing semicolon, as Lotus Domino and scripts write it, leaves the
// rule unambiguous, so it is read as absent rather than losing the event.
func TestRecurrenceRuleWithATrailingSemicolonIsRead(t *testing.T) {
	h, _ := writableCalendarServer()
	mustPutCalendarObject(t, h, "trailing.ics", buildCalendarObject(buildVEvent("trailing",
		"DTSTART:20260105T090000Z", "DURATION:PT1H", "RRULE:FREQ=WEEKLY;BYDAY=MO;COUNT=2;")))
	want := []string{"/dav/calendars/1/trailing.ics"}
	if got := calendarQueryMatches(t, h, timeRangeFilter("20260112T083000Z", "20260112T093000Z")); !slices.Equal(got, want) {
		t.Errorf("second instance matched %v, want %v", got, want)
	}
	if got := calendarQueryMatches(t, h, timeRangeFilter("20260119T083000Z", "20260119T093000Z")); len(got) != 0 {
		t.Errorf("COUNT=2 reached a third instance: %v", got)
	}
	assertPutRefusedAsInvalidData(t, map[string]string{
		"empty part inside the rule": buildCalendarObject(buildVEvent("inner-empty", "RRULE:FREQ=WEEKLY;;COUNT=2")),
	})
}

// RFC 7529 §10: a server that does not support RSCALE SHOULD refuse a rule
// carrying it with 403 and CALDAV:supported-rscale.
func TestUnsupportedRScaleIsRefusedAsSuch(t *testing.T) {
	h, repo := writableCalendarServer()
	rr := putCalendarObject(t, h, "rscale.ics", buildCalendarObject(buildVEvent("rscale",
		"DTSTART;VALUE=DATE:20260217", "RRULE:RSCALE=CHINESE;FREQ=YEARLY;BYMONTH=1;BYMONTHDAY=1")))
	assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-rscale"))
	if len(repo.events) != 0 {
		t.Fatal("refused object was stored")
	}
}

// RFC 7529 §10 has a server advertise CALDAV:supported-rscale-set only when it
// supports RSCALE, which CalCard does not, so the property is not found.
func TestSupportedRScaleSetIsNotAdvertised(t *testing.T) {
	h, _, user := calendarPropertyServer(store.Calendar{})
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:supported-rscale-set"))
	ms := decodeMultistatus(t, rr)
	if len(ms.Responses) != 1 {
		t.Fatalf("PROPFIND answered %d responses, want 1", len(ms.Responses))
	}
	ms.Responses[0].assertPropStatus(t, calQN("supported-rscale-set"), http.StatusNotFound)
}
