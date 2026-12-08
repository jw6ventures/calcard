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

func TestCalendarQueryWithTimeRangeFilter(t *testing.T) {
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:in-range":  {CalendarID: 1, UID: "in-range", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:in-range\r\nDTSTART:20240601T100000Z\r\nDTEND:20240601T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e1", DTStart: &start, DTEnd: &end},
			"1:out-range": {CalendarID: 1, UID: "out-range", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:out-range\r\nDTSTART:20240701T100000Z\r\nDTEND:20240701T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e2", DTStart: ptrTime(time.Date(2024, 7, 1, 10, 0, 0, 0, time.UTC)), DTEnd: ptrTime(time.Date(2024, 7, 1, 12, 0, 0, 0, time.UTC))},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	body := `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav">
		<cal:filter>
			<cal:comp-filter name="VCALENDAR">
				<cal:comp-filter name="VEVENT">
					<cal:time-range start="20240601T000000Z" end="20240630T235959Z"/>
				</cal:comp-filter>
			</cal:comp-filter>
		</cal:filter>
	</cal:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rr.Code)
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "in-range.ics") {
		t.Errorf("expected in-range event, got %s", respBody)
	}
	if strings.Contains(respBody, "out-range.ics") {
		t.Errorf("should not include out-range event, got %s", respBody)
	}
}

func TestFreeBusyQueryReport(t *testing.T) {
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event1": {CalendarID: 1, UID: "event1", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event1\r\nDTSTART:20240601T100000Z\r\nDTEND:20240601T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e1", DTStart: &start, DTEnd: &end},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	body := `<cal:free-busy-query xmlns:cal="urn:ietf:params:xml:ns:caldav">
		<cal:time-range start="20240601T000000Z" end="20240630T235959Z"/>
	</cal:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if rr.Header().Get("Content-Type") != "text/calendar" {
		t.Fatalf("expected text/calendar, got %s", rr.Header().Get("Content-Type"))
	}
	assertPublishedFreeBusy(t, parsedFreeBusyLines(t, rr.Body.String()), []string{
		"FREEBUSY:20240601T100000Z/20240601T120000Z",
	})
}

func TestFreeBusyIncludesDateRange(t *testing.T) {
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event1": {CalendarID: 1, UID: "event1", RawICAL: "ICAL", ETag: "e1", DTStart: &start, DTEnd: &end},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	body := `<cal:free-busy-query xmlns:cal="urn:ietf:params:xml:ns:caldav">
		<cal:time-range start="20240601T000000Z" end="20240630T235959Z"/>
	</cal:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	respBody := rr.Body.String()
	if !strings.Contains(respBody, "DTSTART:20240601T000000Z") {
		t.Errorf("expected DTSTART in freebusy, got %s", respBody)
	}
	if !strings.Contains(respBody, "DTEND:20240630T235959Z") {
		t.Errorf("expected DTEND in freebusy, got %s", respBody)
	}
}

func TestFreeBusyQueryUsesTopLevelTimeRange(t *testing.T) {
	inRangeStart := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	inRangeEnd := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	outOfRangeStart := time.Date(2024, 7, 1, 10, 0, 0, 0, time.UTC)
	outOfRangeEnd := time.Date(2024, 7, 1, 11, 0, 0, 0, time.UTC)

	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:in-range": {
				CalendarID:   1,
				UID:          "in-range",
				ResourceName: "in-range",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:in-range\r\nDTSTART:20240601T100000Z\r\nDTEND:20240601T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "e1",
				DTStart:      &inRangeStart,
				DTEnd:        &inRangeEnd,
			},
			"1:out-of-range": {
				CalendarID:   1,
				UID:          "out-of-range",
				ResourceName: "out-of-range",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:out-of-range\r\nDTSTART:20240701T100000Z\r\nDTEND:20240701T110000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "e2",
				DTStart:      &outOfRangeStart,
				DTEnd:        &outOfRangeEnd,
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	body := `<cal:free-busy-query xmlns:cal="urn:ietf:params:xml:ns:caldav">
		<cal:time-range start="20240601T000000Z" end="20240630T235959Z"/>
	</cal:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "DTSTART:20240601T000000Z") {
		t.Fatalf("expected top-level DTSTART in freebusy, got %s", respBody)
	}
	if !strings.Contains(respBody, "DTEND:20240630T235959Z") {
		t.Fatalf("expected top-level DTEND in freebusy, got %s", respBody)
	}
	assertPublishedFreeBusy(t, parsedFreeBusyLines(t, respBody), []string{
		"FREEBUSY:20240601T100000Z/20240601T120000Z",
	})
}

func TestFreeBusyQuerySkipsDeniedCalendarObjects(t *testing.T) {
	visibleStart := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	visibleEnd := time.Date(2024, 6, 1, 11, 0, 0, 0, time.UTC)
	hiddenStart := time.Date(2024, 6, 2, 12, 0, 0, 0, time.UTC)
	hiddenEnd := time.Date(2024, 6, 2, 13, 0, 0, 0, time.UTC)

	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			1: {ID: 1, UserID: 1, Name: "Shared"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:visible": {CalendarID: 1, UID: "visible", ResourceName: "visible", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:visible\r\nDTSTART:20240601T100000Z\r\nDTEND:20240601T110000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e1", DTStart: &visibleStart, DTEnd: &visibleEnd},
			"1:hidden":  {CalendarID: 1, UID: "hidden", ResourceName: "hidden", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:hidden\r\nDTSTART:20240602T120000Z\r\nDTEND:20240602T130000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e2", DTStart: &hiddenStart, DTEnd: &hiddenEnd},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/1", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read-free-busy"},
		{ResourcePath: "/dav/calendars/1/hidden", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read-free-busy"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, ACLEntries: aclRepo}}

	body := `<cal:free-busy-query xmlns:cal="urn:ietf:params:xml:ns:caldav">
		<cal:time-range start="20240601T000000Z" end="20240630T235959Z"/>
	</cal:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 2}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	assertPublishedFreeBusy(t, parsedFreeBusyLines(t, respBody), []string{
		"FREEBUSY:20240601T100000Z/20240601T110000Z",
	})
	root, err := parseICalendarObject(respBody)
	if err != nil {
		t.Fatalf("free-busy response is not parseable iCalendar: %v", err)
	}
	if len(root.children) != 1 || root.children[0].name != "VFREEBUSY" {
		t.Fatalf("free-busy response exposes resource components: %v", componentNames(t, respBody))
	}
}

func TestFreeBusyQueryConcealsCalendarWhenReadFreeBusyIsExplicitlyDenied(t *testing.T) {
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 11, 0, 0, 0, time.UTC)

	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			delegate.ID: {
				{
					Calendar:   store.Calendar{ID: 1, UserID: 1, Name: "Shared"},
					Shared:     true,
					Editor:     false,
					Privileges: store.CalendarPrivileges{Read: true},
				},
			},
		},
		calendars: map[int64]*store.Calendar{
			1: {ID: 1, UserID: 1, Name: "Shared"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {
				CalendarID:   1,
				UID:          "event",
				ResourceName: "event",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nDTSTART:20240601T100000Z\r\nDTEND:20240601T110000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "e1",
				DTStart:      &start,
				DTEnd:        &end,
			},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/1", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read-free-busy"},
		{ResourcePath: "/dav/calendars/1", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, ACLEntries: aclRepo}}

	body := `<cal:free-busy-query xmlns:cal="urn:ietf:params:xml:ns:caldav">
		<cal:time-range start="20240601T000000Z" end="20240630T235959Z"/>
	</cal:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected explicit read-free-busy deny to conceal the calendar, got %d: %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "need-privileges") || strings.Contains(rr.Body.String(), "read-free-busy") {
		t.Fatalf("concealed free-busy denial exposed privilege details: %s", rr.Body.String())
	}
}
