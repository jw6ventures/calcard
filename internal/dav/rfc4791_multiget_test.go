package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Section 7.9: calendar-multiget REPORT
func TestRFC4791_CalendarMultigetReport(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event1": {CalendarID: 1, UID: "event1", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event1\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e1"},
			"1:event2": {CalendarID: 1, UID: "event2", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event2\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e2"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// RFC 4791 Section 7.9: calendar-multiget with specific hrefs
	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop>
    <D:getetag/>
    <C:calendar-data/>
  </D:prop>
  <D:href>/dav/calendars/1/event1.ics</D:href>
  <D:href>/dav/calendars/1/event2.ics</D:href>
  <D:href>/dav/calendars/1/missing.ics</D:href>
</C:calendar-multiget>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	// §7.9: one DAV:response per requested href, including hrefs that resolve to
	// nothing, which carry a bare 404 status rather than a propstat.
	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t,
		"/dav/calendars/1/event1.ics",
		"/dav/calendars/1/event2.ics",
		"/dav/calendars/1/missing.ics",
	)
	ms.responseForHref(t, "/dav/calendars/1/event1.ics").assertPropValue(t, davQN("getetag"), http.StatusOK, `"e1"`)
	ms.responseForHref(t, "/dav/calendars/1/event2.ics").assertPropValue(t, davQN("getetag"), http.StatusOK, `"e2"`)

	missing := ms.responseForHref(t, "/dav/calendars/1/missing.ics")
	if len(missing.Propstats) != 0 {
		t.Errorf("missing href carries %d propstats, want a bare DAV:status", len(missing.Propstats))
	}
	if got := statusCodeFromLine(t, missing.Status); got != http.StatusNotFound {
		t.Errorf("missing href status = %d, want 404 Not Found", got)
	}
}

// Section 9.6.1: calendar-multiget accepts a CALDAV:comp projection inside
// CALDAV:calendar-data.
func TestRFC4791_CalendarMultigetAcceptsComponentProjection(t *testing.T) {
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
				RawICAL:    "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:event\r\nSUMMARY:Test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// Request to limit returned components
	body := `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-multiget xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop>
    <C:calendar-data>
      <C:comp name="VCALENDAR">
        <C:comp name="VEVENT"/>
      </C:comp>
    </C:calendar-data>
  </D:prop>
  <D:href>/dav/calendars/1/event.ics</D:href>
</C:calendar-multiget>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/calendars/1/event.ics")
	ms.responseForHref(t, "/dav/calendars/1/event.ics").
		assertPropStatus(t, calQN("calendar-data"), http.StatusOK)
}

// Section 7.9: a calendar-multiget run against a calendar object resource has
// exactly one DAV:href, and that href identifies the Request-URI.
func TestRFC4791_CalendarMultigetOnObjectResourceIsScopedToIt(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: store.Now()}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: map[string]*store.Event{
		"1:one": {CalendarID: 1, UID: "one", ResourceName: "one", RawICAL: buildCalendarObject(buildVEvent("one")), ETag: "e1"},
		"1:two": {CalendarID: 1, UID: "two", ResourceName: "two", RawICAL: buildCalendarObject(buildVEvent("two")), ETag: "e2"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	bodyForHrefs := func(hrefs ...string) string {
		var b strings.Builder
		b.WriteString(`<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop>`)
		for _, href := range hrefs {
			b.WriteString(`<D:href>` + href + `</D:href>`)
		}
		b.WriteString(`</C:calendar-multiget>`)
		return b.String()
	}

	for name, body := range map[string]string{
		"no href":           bodyForHrefs(),
		"multiple hrefs":    bodyForHrefs("/dav/calendars/1/one.ics", "/dav/calendars/1/two.ics"),
		"different object":  bodyForHrefs("/dav/calendars/1/two.ics"),
		"foreign authority": bodyForHrefs("http://other.example/dav/calendars/1/one.ics"),
		"another port":      bodyForHrefs("http://example.com:8080/dav/calendars/1/one.ics"),
		"query component":   bodyForHrefs("http://example.com/dav/calendars/1/one.ics?view=full"),
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest("REPORT", "/dav/calendars/1/one.ics", strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Report(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("calendar-multiget = %d, want 400; body: %s", rr.Code, rr.Body.String())
			}
		})
	}

	for name, target := range map[string]string{
		"absolute HTTP URI":        "http://example.com/dav/calendars/1/one.ics",
		"absolute HTTPS URI":       "https://example.com/dav/calendars/1/one.ics",
		"matching query component": "http://example.com/dav/calendars/1/one.ics?view=full",
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest("REPORT", target, strings.NewReader(bodyForHrefs(target)))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()
			h.Report(rr, req)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("valid calendar-multiget = %d, want 207; body: %s", rr.Code, rr.Body.String())
			}
			decodeMultistatus(t, rr).
				responseForHref(t, "/dav/calendars/1/one.ics").
				assertPropStatus(t, davQN("getetag"), http.StatusOK)
		})
	}

	// XML keeps whitespace in element content, but a DAV:href is a URI and a URI
	// carries none, so a client that indents the href it wrote still names the
	// Request-URI.
	t.Run("surrounding padding", func(t *testing.T) {
		req := httptest.NewRequest("REPORT", "/dav/calendars/1/one.ics",
			strings.NewReader(bodyForHrefs("\n    /dav/calendars/1/one.ics\n  ")))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("padded calendar-multiget = %d, want 207; body: %s", rr.Code, rr.Body.String())
		}
		decodeMultistatus(t, rr).
			responseForHref(t, "/dav/calendars/1/one.ics").
			assertPropStatus(t, davQN("getetag"), http.StatusOK)
	})

	t.Run("equivalent collection alias", func(t *testing.T) {
		slug := "work"
		calRepo.accessible[0].Slug = &slug
		req := httptest.NewRequest("REPORT", "/dav/calendars/work/one.ics",
			strings.NewReader(bodyForHrefs("/dav/calendars/1/one.ics")))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("calendar-multiget through an equivalent alias = %d, want 207; body: %s", rr.Code, rr.Body.String())
		}
		decodeMultistatus(t, rr).
			responseForHref(t, "/dav/calendars/1/one.ics").
			assertPropStatus(t, davQN("getetag"), http.StatusOK)
	})
}
