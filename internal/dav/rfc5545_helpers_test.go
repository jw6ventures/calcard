package dav

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// calendarQueryMatches runs a calendar-query REPORT over calendar 1 asking for
// DAV:getetag with filter as its CALDAV:filter content, and returns the hrefs
// of the members it matched, sorted.
func calendarQueryMatches(t *testing.T, h *DavServer, filter string) []string {
	t.Helper()
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(calendarFilterBody(filter)))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("calendar-query = %d, want 207; body: %s", rr.Code, rr.Body.String())
	}
	assertStrictMultistatus(t, rr.Body.Bytes(), []xml.Name{davQN("getetag")})
	ms := decodeMultistatus(t, rr)
	var hrefs []string
	for _, response := range ms.Responses {
		hrefs = append(hrefs, response.Hrefs...)
	}
	slices.Sort(hrefs)
	return hrefs
}

// mustPutCalendarObject PUTs body to calendar 1 as name and stops the test
// unless the server created it.
func mustPutCalendarObject(t *testing.T, h *DavServer, name, body string) *httptest.ResponseRecorder {
	t.Helper()
	rr := putCalendarObject(t, h, name, body)
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT %s = %d, want 201; body: %s", name, rr.Code, rr.Body.String())
	}
	return rr
}

// textMatchFilter is a CALDAV:filter selecting VEVENTs whose property prop
// contains text.
func textMatchFilter(prop, text string) string {
	return `<C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"><C:prop-filter name="` + prop +
		`"><C:text-match>` + text + `</C:text-match></C:prop-filter></C:comp-filter></C:comp-filter>`
}

// westEuropeVTimezone is the Outlook-style definition of Central European time
// under tzid, written as the TZID property's TEXT value.
func westEuropeVTimezone(tzid string) string {
	return buildComponent("VTIMEZONE",
		"TZID:"+tzid,
		buildComponent("STANDARD",
			"DTSTART:16010101T030000",
			"TZOFFSETFROM:+0200",
			"TZOFFSETTO:+0100",
			"RRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=10"),
		buildComponent("DAYLIGHT",
			"DTSTART:16010101T020000",
			"TZOFFSETFROM:+0100",
			"TZOFFSETTO:+0200",
			"RRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=3"))
}

// timeRangeFilter is a CALDAV:filter selecting VEVENTs overlapping
// [start, end).
func timeRangeFilter(start, end string) string {
	return `<C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"><C:time-range start="` + start +
		`" end="` + end + `"/></C:comp-filter></C:comp-filter>`
}

// assertStoredVerbatim fails the test unless the PUT answered with a strong
// ETag and the store holds body octet for octet.
func assertStoredVerbatim(t *testing.T, rr *httptest.ResponseRecorder, repo *fakeEventRepo, uid, body string) {
	t.Helper()
	if rr.Header().Get("ETag") == "" {
		t.Errorf("PUT of %s withheld the ETag of an object stored as sent", uid)
	}
	stored, ok := repo.events[repo.key(1, uid)]
	if !ok {
		t.Fatalf("%s was not stored", uid)
	}
	if stored.RawICAL != body {
		t.Errorf("%s stored as\n%q\nwant\n%q", uid, stored.RawICAL, body)
	}
}

// uidOf is the value of the first UID line of a component built by the
// buildComponent helpers.
func uidOf(t *testing.T, component string) string {
	t.Helper()
	for _, line := range strings.Split(component, "\r\n") {
		if uid, ok := strings.CutPrefix(line, "UID:"); ok {
			return uid
		}
	}
	t.Fatalf("component carries no UID: %q", component)
	return ""
}
