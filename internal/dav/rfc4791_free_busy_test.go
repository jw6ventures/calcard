package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Section 7.10: free-busy-query REPORT
func TestRFC4791_FreeBusyQueryReport(t *testing.T) {
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {
				CalendarID: 1,
				UID:        "event",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nDTSTART:20240601T100000Z\r\nDTEND:20240601T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
				DTStart:    &start,
				DTEnd:      &end,
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// RFC 4791 Section 7.10: free-busy-query REPORT
	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav">
  <C:time-range start="20240601T000000Z" end="20240630T235959Z"/>
</C:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("RFC 4791 Section 7.10: free-busy-query must return 200 OK, got %d", rr.Code)
	}
	assertMediaType(t, rr, "text/calendar")

	// §7.10 makes the body an iCalendar object with exactly one VFREEBUSY, so
	// it is parsed and its component asserted rather than searched for text.
	root, err := parseICalendarObject(rr.Body.String())
	if err != nil {
		t.Fatalf("RFC 4791 Section 7.10: response is not a valid iCalendar object: %v (%s)", err, rr.Body.String())
	}
	if got := root.childCount("VFREEBUSY"); got != 1 {
		t.Fatalf("RFC 4791 Section 7.10: response carries %d VFREEBUSY components, want exactly 1", got)
	}
	freeBusy, _ := namedComponent(root, "VFREEBUSY")

	// RFC 5545 §3.6.4 makes UID and DTSTAMP both REQUIRED in a VFREEBUSY.
	for _, required := range []string{"UID", "DTSTAMP"} {
		if freeBusy.count(required) != 1 {
			t.Errorf("RFC 5545 Section 3.6.4: VFREEBUSY must carry exactly one %s, got %d", required, freeBusy.count(required))
		}
	}
	if freeBusy.count("FREEBUSY") == 0 {
		t.Error("RFC 4791 Section 7.10: Response must include FREEBUSY properties")
	}
	if got := freeBusy.value("DTSTART"); got != "20240601T000000Z" {
		t.Errorf("VFREEBUSY DTSTART = %q, want the requested range start", got)
	}
	if got := freeBusy.value("DTEND"); got != "20240630T235959Z" {
		t.Errorf("VFREEBUSY DTEND = %q, want the requested range end", got)
	}
	assertPublishedFreeBusy(t, parsedFreeBusyLines(t, rr.Body.String()), []string{
		"FREEBUSY:20240601T100000Z/20240601T120000Z",
	})
}

// Two free-busy reports answered inside the same second still name two
// different VFREEBUSY components, so a client caching by UID cannot collapse
// them.
func TestRFC4791_FreeBusyResponseUIDIsUnique(t *testing.T) {
	h := &DavServer{}
	tr := &timeRange{Start: "20240601T000000Z", End: "20240630T235959Z"}

	uidOf := func(body string) string {
		t.Helper()
		root, err := parseICalendarObject(body)
		if err != nil {
			t.Fatalf("free-busy response is not a valid iCalendar object: %v", err)
		}
		freeBusy, _ := namedComponent(root, "VFREEBUSY")
		if freeBusy == nil {
			t.Fatal("free-busy response carries no VFREEBUSY")
		}
		return freeBusy.value("UID")
	}

	first := uidOf(mustReportText(h.generateFreeBusy(t.Context(), nil, tr)))
	second := uidOf(mustReportText(h.generateFreeBusy(t.Context(), nil, tr)))
	if first == "" {
		t.Fatal("VFREEBUSY carries no UID")
	}
	if first == second {
		t.Fatalf("two free-busy responses share the UID %q", first)
	}
}

func TestFreeBusyResponseUIDFallbackIsUnique(t *testing.T) {
	fixed := time.Date(2024, 6, 1, 10, 0, 0, 123, time.UTC)
	first := freeBusyUIDSuffixFrom(strings.NewReader(""), fixed)
	second := freeBusyUIDSuffixFrom(strings.NewReader(""), fixed)
	if first == second {
		t.Fatalf("two entropy failures at the same instant produced %q", first)
	}
}

// Section 7.10: free-busy-query with no matching events returns empty VFREEBUSY
func TestRFC4791_FreeBusyQueryNoMatches(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav">
  <C:time-range start="20240601T000000Z" end="20240630T235959Z"/>
</C:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("RFC 4791 Section 7.10: free-busy-query must return 200 OK, got %d", rr.Code)
	}
	if periods := parsedFreeBusyLines(t, rr.Body.String()); len(periods) != 0 {
		t.Errorf("RFC 4791 Section 7.10: empty result published periods %v", periods)
	}
}

// Section 7.10: free-busy-query on calendar object resource must be forbidden
func TestRFC4791_FreeBusyQueryOnCalendarObjectForbidden(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav">
  <C:time-range start="20240601T000000Z" end="20240630T235959Z"/>
</C:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/event.ics", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusForbidden {
		t.Errorf("RFC 4791 Section 7.10: free-busy-query on calendar object must return 403, got %d", rr.Code)
	}
}

// Section 7.10: free-busy-query without privileges must return 404
func TestRFC4791_FreeBusyQueryUnauthorizedReturnsNotFound(t *testing.T) {
	calRepo := &fakeCalendarRepo{accessible: []store.CalendarAccess{}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav">
  <C:time-range start="20240601T000000Z" end="20240630T235959Z"/>
</C:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Errorf("RFC 4791 Section 7.10: free-busy-query without access must return 404, got %d", rr.Code)
	}
}
