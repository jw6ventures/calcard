package dav

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Section 7.8: calendar-query REPORT
func TestRFC4791_CalendarQueryReportBasic(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {CalendarID: 1, UID: "event", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// RFC 4791 Section 7.8: calendar-query with filter
	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop>
    <D:getetag/>
    <C:calendar-data/>
  </D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT"/>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/calendars/1/event.ics")
	resp := ms.responseForHref(t, "/dav/calendars/1/event.ics")
	resp.assertPropValue(t, davQN("getetag"), http.StatusOK, `"e"`)
	// encoding/xml normalizes CRLF to LF in character data, so the comparison is
	// against the LF form of the stored octets.
	resp.assertPropValue(t, calQN("calendar-data"), http.StatusOK,
		"BEGIN:VCALENDAR\nBEGIN:VEVENT\nUID:event\nEND:VEVENT\nEND:VCALENDAR")
}

// Section 7.2: support for the calendaring reports on ordinary collections is a
// MAY. CalCard declines it, which is compliant, so this pins the decline rather
// than asserting a requirement. RFC 3253 §3.6 fixes the shape of that decline:
// 403 naming DAV:supported-report under a top-level DAV:error. Calendar object
// resources are covered by the separate mandatory-target tests below.
func TestRFC4791_CalendarReports_OnOrdinaryCollection_AreDeclined(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {CalendarID: 1, UID: "event", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	tests := []struct {
		name string
		body string
	}{
		{
			name: "calendar-query",
			body: `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop>
    <C:calendar-data/>
  </D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT"/>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`,
		},
		{
			name: "calendar-multiget",
			body: `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop>
    <C:calendar-data/>
  </D:prop>
  <D:href>/dav/calendars/1/event.ics</D:href>
</C:calendar-multiget>`,
		},
	}

	// The DAV root and the two home collections are all ordinary collections.
	collections := []string{"/dav/", "/dav/calendars/", "/dav/addressbooks/"}

	for _, tt := range tests {
		for _, collection := range collections {
			t.Run(tt.name+" on "+collection, func(t *testing.T) {
				req := httptest.NewRequest("REPORT", collection, strings.NewReader(tt.body))
				req = req.WithContext(auth.WithUser(req.Context(), user))
				rr := httptest.NewRecorder()

				h.Report(rr, req)

				assertErrorConditions(t, rr, http.StatusForbidden, davQN("supported-report"))
			})
		}
	}
}

// Section 7: calendar-query and calendar-multiget run against the resource the
// Request-URI names. A URI naming no resource has nothing to report on, so it
// is a request-level 404 -- an empty multistatus would tell the client the
// resource exists and matched nothing.
func TestRFC4791_ReportOnMissingCalendarObjectIsNotFound(t *testing.T) {
	bodies := map[string]string{
		"calendar-query": `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter>
</C:calendar-query>`,
		"calendar-multiget": `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/></D:prop>
  <D:href>/dav/calendars/1/missing.ics</D:href>
</C:calendar-multiget>`,
	}

	t.Run("ordinary calendar", func(t *testing.T) {
		for name, body := range bodies {
			t.Run(name, func(t *testing.T) {
				calRepo := &fakeCalendarRepo{accessible: []store.CalendarAccess{
					{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
				}}
				// The collection holds a sibling, so only the named resource is
				// missing -- the calendar itself resolves.
				eventRepo := &fakeEventRepo{events: map[string]*store.Event{
					"1:present": {CalendarID: 1, UID: "present", ResourceName: "present", ETag: "etag",
						RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:present\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"},
				}}
				h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

				req := httptest.NewRequest("REPORT", "/dav/calendars/1/missing.ics", strings.NewReader(body))
				req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
				rr := httptest.NewRecorder()

				h.Report(rr, req)

				if rr.Code != http.StatusNotFound {
					t.Errorf("%s on a missing object = %d, want 404; body: %s", name, rr.Code, rr.Body.String())
				}
			})
		}
	})

	t.Run("virtual birthday calendar", func(t *testing.T) {
		birthday := time.Date(1990, 5, 15, 0, 0, 0, 0, time.UTC)
		displayName := "Alice Example"
		for name, body := range bodies {
			t.Run(name, func(t *testing.T) {
				h := &DavServer{store: &store.Store{
					Calendars: &fakeCalendarRepo{},
					Events:    &fakeEventRepo{},
					Contacts: &fakeContactRepo{contacts: map[string]*store.Contact{
						"5:alice": {AddressBookID: 5, UID: "alice", DisplayName: &displayName, Birthday: &birthday},
					}},
				}}

				target := fmt.Sprintf("/dav/calendars/%d/missing.ics", birthdayCalendarID)
				if name == "calendar-multiget" {
					body = strings.Replace(body, "/dav/calendars/1/missing.ics", target, 1)
				}
				req := httptest.NewRequest("REPORT", target, strings.NewReader(body))
				req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
				rr := httptest.NewRecorder()

				h.Report(rr, req)

				if rr.Code != http.StatusNotFound {
					t.Errorf("%s on a missing birthday object = %d, want 404; body: %s", name, rr.Code, rr.Body.String())
				}
			})
		}
	})

	// An existing object still answers with a multistatus, so the 404 is scoped
	// to a Request-URI that names nothing.
	t.Run("existing object still reports", func(t *testing.T) {
		calRepo := &fakeCalendarRepo{accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		}}
		eventRepo := &fakeEventRepo{events: map[string]*store.Event{
			"1:present": {CalendarID: 1, UID: "present", ResourceName: "present", ETag: "etag",
				RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:present\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"},
		}}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

		req := httptest.NewRequest("REPORT", "/dav/calendars/1/present.ics", strings.NewReader(bodies["calendar-query"]))
		req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/1/present.ics")
	})
}

// Section 7.8: calendar-query with Multiple Filters
func TestRFC4791_CalendarQueryWithMultipleFilters(t *testing.T) {
	start := time.Date(2024, 6, 15, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 15, 11, 0, 0, 0, time.UTC)
	nomatchStart := time.Date(2024, 7, 15, 10, 0, 0, 0, time.UTC)

	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:match": {
				CalendarID: 1,
				UID:        "match",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:match\r\nSUMMARY:Important Meeting\r\nDTSTART:20240615T100000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e1",
				DTStart:    &start,
				DTEnd:      &end,
			},
			"1:nomatch": {
				CalendarID: 1,
				UID:        "nomatch",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:nomatch\r\nSUMMARY:Other Event\r\nDTSTART:20240715T100000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e2",
				DTStart:    &nomatchStart,
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// Combining time-range and text-match filters
	body := `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT">
        <C:time-range start="20240601T000000Z" end="20240630T235959Z"/>
        <C:prop-filter name="SUMMARY">
          <C:text-match>Important</C:text-match>
        </C:prop-filter>
      </C:comp-filter>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/1/match.ics")
}

// Section 9.8: the CALDAV:timezone XML element. §9.5 admits it only as the last
// child of CALDAV:calendar-query -- §9.11's free-busy-query content model is
// `(time-range)` and takes no timezone -- so this is a calendar-query test.
//
// The half this asserts is that a request carrying a timezone is accepted and
// answered normally. §7.3 resolution of floating values against it is
// asserted by TestRFC4791_ExpandResolvesFloatingValuesThroughTheReportTimezone.
func TestRFC4791_TimezoneXMLElement(t *testing.T) {
	start := time.Date(2024, 6, 15, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 15, 11, 0, 0, 0, time.UTC)
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {
				CalendarID:   1,
				UID:          "event",
				ResourceName: "event",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nDTSTART:20240615T100000Z\r\nDTEND:20240615T110000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "e1",
				DTStart:      &start,
				DTEnd:        &end,
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// §9.8 requires a valid iCalendar object with a single VTIMEZONE, which is
	// the VCALENDAR-wrapped form.
	body := `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT">
        <C:time-range start="20240601T000000Z" end="20240630T235959Z"/>
      </C:comp-filter>
    </C:comp-filter>
  </C:filter>
  <C:timezone>BEGIN:VCALENDAR
VERSION:2.0
PRODID:-//CalCard//Strict Suite//EN
BEGIN:VTIMEZONE
TZID:America/New_York
BEGIN:STANDARD
DTSTART:20071104T020000
TZOFFSETFROM:-0400
TZOFFSETTO:-0500
TZNAME:EST
END:STANDARD
END:VTIMEZONE
END:VCALENDAR</C:timezone>
</C:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/calendars/1/event.ics")
	ms.responseForHref(t, "/dav/calendars/1/event.ics").
		assertPropStatus(t, davQN("getetag"), http.StatusOK)
}
