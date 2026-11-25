package dav

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/util"
)

// Section 5.2: Calendar Collection Properties
func TestRFC4791_CalendarCollectionMustHaveResourceType(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1, PrimaryEmail: "test@example.com"}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
	resp.assertPropChildNames(t, davQN("resourcetype"), davQN("collection"), calQN("calendar"))
	calendar := resp.assertPropStatus(t, davQN("resourcetype"), http.StatusOK).child(t, calQN("calendar"))
	text, err := scalarText(calendar)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(text) != "" {
		t.Errorf("CALDAV:calendar value = %q, want an empty element", text)
	}
}

// Section 5.2.3: CalCard defines supported-calendar-component-set, so its
// advertised value must accurately describe the component types it accepts.
// Defining the property is a MAY; this test does not make it mandatory.
func TestRFC4791_SupportedCalendarComponentSetAdvertisedValue(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	// §5.2.3 keeps the property out of DAV:allprop, so the value is observed
	// through a named request.
	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop><cal:supported-calendar-component-set/></d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertSupportedComponents(t, "VEVENT", "VTODO", "VJOURNAL", "VFREEBUSY")
}

// Section 5.2.4: supported-calendar-data Property
func TestRFC4791_CalendarDataContentTypeTextCalendar(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {CalendarID: 1, UID: "event", RawICAL: "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest(http.MethodGet, "/dav/calendars/1/event.ics", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Get(rr, req)

	// §2 and §5.2.4: iCalendar is the calendar object resource media type. The
	// parameters are the server's business — RFC 5545 §3.1 admits charset and
	// component on text/calendar — so only the media type itself is asserted.
	assertMediaType(t, rr, "text/calendar")
}

// Section 7: a calendar collection advertises every report it supports in
// DAV:supported-report-set (RFC 3253 §3.1.5).
//
// RFC 4791 requires only the three calendaring reports. DAV:sync-collection
// (RFC 6578 §3.2) and DAV:expand-property (RFC 3253 §3.8) appear in the
// expectation because the assertion is over the exact set: the property names
// every report the server supports, so an advertisement CalCard makes cannot be
// left out of the expectation without weakening it into a containment check.
// Those two reports' own behavior belongs to their own suites.
func TestRFC4791_SupportedReportSetProperty(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	ms := decodeMultistatus(t, rr)
	resp := ms.responseForHref(t, "/dav/calendars/1/")
	resp.assertSupportedReports(t,
		calQN("calendar-query"),
		calQN("calendar-multiget"),
		calQN("free-busy-query"),
		davQN("sync-collection"),
		davQN("expand-property"),
		davQN("acl-principal-prop-set"),
		davQN("principal-match"),
		davQN("principal-property-search"),
	)
}

// Sections 4.2 and 5.3.1.1: a calendar collection may not contain another one,
// so the Request-URI of a MKCALENDAR inside one identifies no location where a
// calendar collection can be created.
//
// The parent is a real, accessible calendar collection, which is what makes the
// request the nesting attempt the test names: against an empty repository the
// same 403 is equally consistent with a server that rejects an unknown parent
// and happily nests under a known one. The postcondition is asserted too — a
// rejected MKCALENDAR creates nothing — since a status alone does not say the
// collection was left uncreated.
func TestRFC4791_NoNestedCalendarCollections(t *testing.T) {
	for _, requestPath := range []string{"/dav/calendars/1/nested/", "/dav/calendars/1/ordinary/nested/"} {
		t.Run(requestPath, func(t *testing.T) {
			parent := &store.Calendar{ID: 1, UserID: 1, Name: "Test"}
			calRepo := &fakeCalendarRepo{
				calendars:  map[int64]*store.Calendar{1: parent},
				accessible: []store.CalendarAccess{{Calendar: *parent, Editor: true}},
			}
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
			user := &store.User{ID: 1}

			req := httptest.NewRequest("MKCALENDAR", requestPath, nil)
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Mkcalendar(rr, req)

			if rr.Code != http.StatusForbidden {
				t.Errorf("MKCALENDAR inside a calendar collection = %d, want 403 Forbidden; body: %s", rr.Code, rr.Body.String())
			}
			if len(calRepo.calendars) != 1 || calRepo.calendars[1] != parent {
				t.Errorf("a rejected MKCALENDAR changed the collection set: %v", calRepo.calendars)
			}
			if len(calRepo.accessible) != 1 {
				t.Errorf("a rejected MKCALENDAR granted access to %d collections, want the parent alone", len(calRepo.accessible))
			}
		})
	}
}

// Section 5.2.1: calendar-description Property
func TestRFC4791_CalendarDescriptionProperty(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "My Calendar", Description: util.StrPtr("Personal events"), UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <c:calendar-description/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropValue(t, calQN("calendar-description"), http.StatusOK, "Personal events")
}

// §5.2.2 and §5.3.1.1 both require CALDAV:calendar-timezone to hold a valid
// iCalendar object containing one VTIMEZONE, so the served value carries a
// VCALENDAR envelope rather than a bare component. §5.2.2 also makes the property
// a SHOULD on every calendar collection, which the default value satisfies for a
// collection that has never had one set.
func TestRFC4791_CalendarCollection_CalendarTimezoneIsWrappedICalendarObject(t *testing.T) {
	now := store.Now()
	// A 1.1.x release stored a bare component, complete in itself, that only
	// lacks the VCALENDAR §5.2.2 requires around it.
	stored := "BEGIN:VTIMEZONE\nTZID:America/Chicago\n" +
		"BEGIN:STANDARD\nDTSTART:19701101T020000\nTZOFFSETFROM:-0500\nTZOFFSETTO:-0600\nEND:STANDARD\n" +
		"END:VTIMEZONE"
	// A 1.1.x release also stored incomplete components, which a VCALENDAR
	// envelope alone cannot make valid.
	invalidStored := "BEGIN:VTIMEZONE\nTZID:America/Chicago\nEND:VTIMEZONE"
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Legacy", Timezone: &stored, UpdatedAt: now}, Editor: true},
			{Calendar: store.Calendar{ID: 3, UserID: 1, Name: "Invalid Legacy", Timezone: &invalidStored, UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:calendar-timezone/>
  </d:prop>
</d:propfind>`

	// The default value and a stored bare fragment must both come back wrapped:
	// the property's value is an iCalendar object either way.
	for _, href := range []string{"/dav/calendars/1/", "/dav/calendars/2/", "/dav/calendars/3/"} {
		req := httptest.NewRequest("PROPFIND", href, strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		timezone := decodeMultistatus(t, rr).
			responseForHref(t, href).
			assertPropStatus(t, calQN("calendar-timezone"), http.StatusOK).
			Value()

		// The value is iCalendar, not XML, so it stays a string comparison.
		if !strings.HasPrefix(timezone, "BEGIN:VCALENDAR") || !strings.HasSuffix(timezone, "END:VCALENDAR") {
			t.Errorf("%s calendar-timezone = %q, want a VCALENDAR-wrapped iCalendar object", href, timezone)
		}
		if !validCalendarTimezone(timezone) {
			t.Errorf("%s calendar-timezone = %q, want a value carrying exactly one VTIMEZONE with a TZID", href, timezone)
		}
		if href == "/dav/calendars/3/" && timezone != defaultCalendarTimezone {
			t.Errorf("%s calendar-timezone = %q, want the valid server default for invalid legacy data", href, timezone)
		}
	}
}

func TestRFC4791_CalendarCollection_CalendarTimezone_NotInAllprop(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropAbsent(t, calQN("calendar-timezone"))
}

func TestRFC4791_CalendarCollection_Propfind_SupportedCalendarData_Advertised(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:supported-calendar-data/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	supported := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropStatus(t, calQN("supported-calendar-data"), http.StatusOK)

	if got := qnList(supported.childNames()); got != qnList([]xml.Name{calQN("calendar-data")}) {
		t.Fatalf("supported-calendar-data children = %s, want %s", got, qnString(calQN("calendar-data")))
	}
	data := supported.child(t, calQN("calendar-data"))
	text, err := scalarText(data)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(text) != "" {
		t.Errorf("supported-calendar-data calendar-data value = %q, want an empty element", text)
	}
	if got := data.attr("content-type"); got != "text/calendar" {
		t.Errorf("supported-calendar-data content-type = %q, want \"text/calendar\"", got)
	}
	if got := data.attr("version"); got != "2.0" {
		t.Errorf("supported-calendar-data version = %q, want \"2.0\"", got)
	}
}

func TestRFC4791_CalendarCollection_SupportedCalendarData_NotInAllprop(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropAbsent(t, calQN("supported-calendar-data"))
}

func TestRFC4791_CalendarCollection_Propfind_MaxResourceSizeAdvertised(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:max-resource-size/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	// helpers.go advertises the limit unconditionally, so the RFC's "or 404"
	// alternative is not a branch this server can take.
	size := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropInt(t, calQN("max-resource-size"))

	if size != maxDAVBodyBytes {
		t.Errorf("max-resource-size = %d, want %d", size, maxDAVBodyBytes)
	}
}

func TestRFC4791_CalendarCollection_Propfind_MinMaxDateTimeAdvertised(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:min-date-time/>
    <cal:max-date-time/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
	minTime := resp.assertPropDateTime(t, calQN("min-date-time"))
	maxTime := resp.assertPropDateTime(t, calQN("max-date-time"))

	if !minTime.Before(maxTime) {
		t.Errorf("min-date-time %s is not before max-date-time %s", minTime, maxTime)
	}
}

// Section 5.2.9: max-attendees-per-instance Property
func TestRFC4791_MaxAttendeesPerInstanceProperty(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <c:max-attendees-per-instance/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	// §5.2.9 makes the property a MAY, but CalCard enforces the limit, so the
	// value it advertises must match the one it enforces.
	got := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropInt(t, calQN("max-attendees-per-instance"))
	if got != ical.MaxAttendeesPerInstance {
		t.Errorf("max-attendees-per-instance = %d, want %d", got, ical.MaxAttendeesPerInstance)
	}
}

// Section 5.2.8: max-instances Property
func TestRFC4791_MaxInstancesProperty(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <c:max-instances/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	// §5.2.8 makes the property a MAY, but CalCard enforces the limit, so the
	// value it advertises must match the one it enforces.
	got := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropInt(t, calQN("max-instances"))
	if got != ical.MaxRecurrenceInstances {
		t.Errorf("max-instances = %d, want %d", got, ical.MaxRecurrenceInstances)
	}
}

// Section 5.2.10 & 5.3.2.1: PROPPATCH Preconditions
func TestRFC4791_ProppatchOnReadOnlyProperties(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	// The settable displayname rides along so the RFC 4918 §9.2 rule that no
	// instruction takes effect when one fails is asserted alongside the
	// protected-property failure itself.
	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propertyupdate xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
  <d:set>
    <d:prop>
      <c:supported-calendar-component-set>
        <c:comp name="VEVENT"/>
      </c:supported-calendar-component-set>
      <d:displayname>Renamed</d:displayname>
    </d:prop>
  </d:set>
</d:propertyupdate>`

	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/1/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Proppatch(rr, req)

	ms := decodeMultistatus(t, rr)
	resp := ms.responseForHref(t, "/dav/calendars/1/")
	resp.assertPropstatNames(t, http.StatusForbidden, calQN("supported-calendar-component-set"))
	resp.assertPropstatNames(t, http.StatusFailedDependency, davQN("displayname"))
}

// allpropCalendarResponse runs a DAV:allprop PROPFIND against the calendar
// collection and returns its response.
func allpropCalendarResponse(t *testing.T, h *DavServer, user *store.User) davResponse {
	t.Helper()
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Propfind(rr, req)
	return decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
}

// Sections 5.2.1 through 5.2.9, 6.2.1 and 7.5.1: each of these properties
// carries a SHOULD NOT against being returned by DAV:allprop. The rule is
// absence, not a 404 -- allprop reports the properties the server chooses to
// expose that way, so an excluded one is simply not in the response at all.
func TestRFC4791_CalendarCollection_AllpropExcludesCalDAVProperties(t *testing.T) {
	description := "Personal events"
	h, _, user := calendarPropertyServer(store.Calendar{Description: &description})
	resp := allpropCalendarResponse(t, h, user)

	excluded := []xml.Name{
		calQN("calendar-description"),
		calQN("calendar-timezone"),
		calQN("supported-calendar-component-set"),
		calQN("supported-calendar-data"),
		calQN("supported-collation-set"),
		calQN("calendar-home-set"),
		calQN("max-resource-size"),
		calQN("min-date-time"),
		calQN("max-date-time"),
		calQN("max-instances"),
		calQN("max-attendees-per-instance"),
	}
	for _, name := range excluded {
		resp.assertPropAbsent(t, name)
	}

	// The response is still a real allprop response rather than an empty one, so
	// the assertions above measure exclusion and not a broken request.
	resp.assertPropStatus(t, davQN("resourcetype"), http.StatusOK)
	resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "Test")
}

// Section 5.2.1: a defined CALDAV:calendar-description carries the xml:lang it
// was set with. RFC 4918 §4.3 ties the language to the value, so a PROPPATCH
// that declares one is answered by a PROPFIND that returns it.
func TestRFC4791_CalendarDescriptionRoundTripsXMLLang(t *testing.T) {
	h, _, user := calendarPropertyServer(store.Calendar{})

	patch := `<?xml version="1.0" encoding="utf-8"?>
<d:propertyupdate xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:set>
    <d:prop>
      <cal:calendar-description xml:lang="fr-CA">Réunions</cal:calendar-description>
    </d:prop>
  </d:set>
</d:propertyupdate>`
	req := httptest.NewRequest("PROPPATCH", "/dav/calendars/1/", strings.NewReader(patch))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Proppatch(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropstatNames(t, http.StatusOK, calQN("calendar-description"))

	rr = httptest.NewRecorder()
	h.Propfind(rr, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:calendar-description"))

	description := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropStatus(t, calQN("calendar-description"), http.StatusOK)
	if got := description.Value(); got != "Réunions" {
		t.Errorf("calendar-description = %q, want %q", got, "Réunions")
	}
	if got := description.attr("lang"); got != "" {
		t.Errorf(`unqualified attr("lang") = %q, want the attribute to be namespaced`, got)
	}
	lang := ""
	for _, attr := range description.Attr {
		if attr.Name.Local == "lang" && attr.Name.Space == xmlNamespaceURI {
			lang = attr.Value
		}
	}
	if lang != "fr-CA" {
		t.Errorf("calendar-description xml:lang = %q, want %q", lang, "fr-CA")
	}
}

// Section 5.2.1: a description set with no xml:lang comes back with none, so the
// attribute is not invented.
func TestRFC4791_CalendarDescriptionWithoutXMLLangCarriesNoAttribute(t *testing.T) {
	description := "Personal events"
	h, _, user := calendarPropertyServer(store.Calendar{Description: &description})

	rr := httptest.NewRecorder()
	h.Propfind(rr, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:calendar-description"))

	element := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropStatus(t, calQN("calendar-description"), http.StatusOK)
	for _, attr := range element.Attr {
		if attr.Name.Local == "lang" {
			t.Errorf("calendar-description carries xml:lang %q, want none", attr.Value)
		}
	}
}

// Sections 5.2.3, 5.2.4, 5.2.5 through 5.2.9 and 7.5.1: every one of these
// properties is protected, so a PROPPATCH naming it fails. RFC 4918 §9.2 also
// makes every other instruction in the request fail with 424, which the
// settable displayname riding along proves.
func TestRFC4791_ProtectedCalendarPropertiesRejectProppatch(t *testing.T) {
	protected := []struct {
		name    xml.Name
		element string
	}{
		{calQN("supported-calendar-component-set"), `<cal:supported-calendar-component-set><cal:comp name="VEVENT"/></cal:supported-calendar-component-set>`},
		{calQN("supported-calendar-data"), `<cal:supported-calendar-data><cal:calendar-data content-type="text/calendar" version="2.0"/></cal:supported-calendar-data>`},
		{calQN("supported-collation-set"), `<cal:supported-collation-set><cal:supported-collation>i;octet</cal:supported-collation></cal:supported-collation-set>`},
		{calQN("max-resource-size"), `<cal:max-resource-size>1024</cal:max-resource-size>`},
		{calQN("min-date-time"), `<cal:min-date-time>19700101T000000Z</cal:min-date-time>`},
		{calQN("max-date-time"), `<cal:max-date-time>20991231T235959Z</cal:max-date-time>`},
		{calQN("max-instances"), `<cal:max-instances>10</cal:max-instances>`},
		{calQN("max-attendees-per-instance"), `<cal:max-attendees-per-instance>5</cal:max-attendees-per-instance>`},
		// §9.6 makes calendar-data a REPORT selector rather than a WebDAV
		// property, so PROPPATCH must not accept it either.
		{calQN("calendar-data"), `<cal:calendar-data>BEGIN:VCALENDAR
END:VCALENDAR</cal:calendar-data>`},
	}

	for _, tc := range protected {
		t.Run(tc.name.Local, func(t *testing.T) {
			h, calRepo, user := calendarPropertyServer(store.Calendar{})

			body := `<?xml version="1.0" encoding="utf-8"?>
<d:propertyupdate xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:set>
    <d:prop>` + tc.element + `<d:displayname>Renamed</d:displayname></d:prop>
  </d:set>
</d:propertyupdate>`
			req := httptest.NewRequest("PROPPATCH", "/dav/calendars/1/", strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Proppatch(rr, req)

			resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
			resp.assertPropstatNames(t, http.StatusForbidden, tc.name)
			resp.assertPropstatNames(t, http.StatusFailedDependency, davQN("displayname"))
			if got := calRepo.calendars[1].Name; got != "Test" {
				t.Errorf("displayname was applied (%q) despite the failed instruction", got)
			}
		})
	}
}

// Section 5.2.3: CALDAV:comp name="VTIMEZONE" is advertised only by a server
// that stores VTIMEZONE-only calendar object resources. CalCard does not, so it
// must not appear in the advertised set.
func TestRFC4791_SupportedCalendarComponentSetOmitsVTimezone(t *testing.T) {
	h, _, user := calendarPropertyServer(store.Calendar{})

	rr := httptest.NewRecorder()
	h.Propfind(rr, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:supported-calendar-component-set"))

	set := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropStatus(t, calQN("supported-calendar-component-set"), http.StatusOK)
	for _, child := range set.Children {
		if child.attr("name") == "VTIMEZONE" {
			t.Error("supported-calendar-component-set advertises VTIMEZONE, which CalCard cannot store as a calendar object resource")
		}
	}

	// A VTIMEZONE-only object is refused, which is what makes the omission true.
	// Only the refusal is asserted: which precondition names it, and the §1.3
	// status that precondition carries, are the PUT validation rows.
	timezoneOnly := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:" + testProdID + "\r\n" +
		"BEGIN:VTIMEZONE\r\nTZID:UTC\r\nEND:VTIMEZONE\r\nEND:VCALENDAR\r\n"
	req := newCalendarPutRequest("/dav/calendars/1/tz.ics", strings.NewReader(timezoneOnly))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()
	h.Put(rr, req)
	if rr.Code < 400 {
		t.Errorf("PUT of a VTIMEZONE-only resource = %d, want a refusal; body: %s", rr.Code, rr.Body.String())
	}

	rr = httptest.NewRecorder()
	getReq := httptest.NewRequest(http.MethodGet, "/dav/calendars/1/tz.ics", nil)
	getReq = getReq.WithContext(auth.WithUser(getReq.Context(), user))
	h.Get(rr, getReq)
	if rr.Code != http.StatusNotFound {
		t.Errorf("GET after the refused PUT = %d, want 404: the resource must not have been stored", rr.Code)
	}
}

// Section 5.2.3: with no CALDAV:supported-calendar-component-set of its own, a
// collection accepts every component type the server implements.
func TestRFC4791_CollectionWithoutComponentSetAcceptsEveryComponentType(t *testing.T) {
	if got := calendarSupportedComponents(nil); !slices.Equal(got, store.DefaultSupportedCalendarComponents) {
		t.Fatalf("calendarSupportedComponents(nil) = %v, want the server default %v", got, store.DefaultSupportedCalendarComponents)
	}

	objects := map[string]string{
		"VEVENT":    buildCalendarObject(buildVEvent("absent-set-event")),
		"VTODO":     buildCalendarObject(buildVTodo("absent-set-todo")),
		"VJOURNAL":  buildCalendarObject(buildVJournal("absent-set-journal")),
		"VFREEBUSY": buildCalendarObject(buildVFreeBusy("absent-set-freebusy")),
	}
	for component, data := range objects {
		t.Run(component, func(t *testing.T) {
			// SupportedComponents is nil, so the collection defines no set.
			h, _, user := calendarPropertyServer(store.Calendar{})
			req := newCalendarPutRequest("/dav/calendars/1/"+strings.ToLower(component)+".ics", strings.NewReader(data))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Put(rr, req)

			if rr.Code != http.StatusCreated {
				t.Errorf("PUT of a %s object into a collection defining no component set = %d, want 201; body: %s", component, rr.Code, rr.Body.String())
			}
		})
	}
}

// Section 5.2.4: with no CALDAV:supported-calendar-data of its own a collection
// accepts only text/calendar version 2.0, which is exactly the single pair
// CalCard advertises everywhere.
func TestRFC4791_SupportedCalendarDataIsTextCalendarVersionTwo(t *testing.T) {
	h, _, user := calendarPropertyServer(store.Calendar{})

	rr := httptest.NewRecorder()
	h.Propfind(rr, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:supported-calendar-data"))

	advertised := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropStatus(t, calQN("supported-calendar-data"), http.StatusOK)
	child := assertSoleChild(t, advertised, calQN("calendar-data"))
	if got, want := child.attr("content-type"), "text/calendar"; got != want {
		t.Errorf("supported-calendar-data content-type = %q, want %q", got, want)
	}
	if got, want := child.attr("version"), "2.0"; got != want {
		t.Errorf("supported-calendar-data version = %q, want %q", got, want)
	}

	// The advertised pair is the one accepted, and nothing else is.
	rejected := map[string]string{
		"text/vcard":       "text/vcard; charset=utf-8",
		"application/json": "application/json",
	}
	for name, contentType := range rejected {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/dav/calendars/1/x.ics", strings.NewReader(buildCalendarObject(buildVEvent("media-type"))))
			req.Header.Set("Content-Type", contentType)
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()
			h.Put(rr, req)
			assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-data"))
		})
	}
}

// Section 5.2.10: a PROPPATCH of CALDAV:calendar-timezone requires a valid
// iCalendar object containing exactly one VTIMEZONE.
func TestRFC4791_ProppatchCalendarTimezoneRequiresOneVTimezone(t *testing.T) {
	valid := "BEGIN:VCALENDAR\nVERSION:2.0\nPRODID:" + testProdID +
		"\nBEGIN:VTIMEZONE\nTZID:America/Chicago\nBEGIN:STANDARD\nDTSTART:19701101T020000\nTZOFFSETFROM:-0500\nTZOFFSETTO:-0600\nEND:STANDARD\nEND:VTIMEZONE\nEND:VCALENDAR"

	tests := []struct {
		name       string
		value      string
		wantStatus int
	}{
		{name: "valid object", value: valid, wantStatus: http.StatusOK},
		{
			name:       "bare component is not an iCalendar object",
			value:      "BEGIN:VTIMEZONE\nTZID:America/Chicago\nEND:VTIMEZONE",
			wantStatus: http.StatusConflict,
		},
		{
			name:       "two VTIMEZONE components",
			value:      "BEGIN:VCALENDAR\nVERSION:2.0\nBEGIN:VTIMEZONE\nTZID:A\nEND:VTIMEZONE\nBEGIN:VTIMEZONE\nTZID:B\nEND:VTIMEZONE\nEND:VCALENDAR",
			wantStatus: http.StatusConflict,
		},
		{
			name:       "no VTIMEZONE at all",
			value:      "BEGIN:VCALENDAR\nVERSION:2.0\nEND:VCALENDAR",
			wantStatus: http.StatusConflict,
		},
		// The value is stored verbatim and served back, so an envelope missing
		// what RFC 5545 §3.6 requires, or a VTIMEZONE missing what §3.6.5
		// requires, would hand clients an object they cannot parse.
		{
			name:       "envelope without PRODID",
			value:      strings.Replace(valid, "PRODID:"+testProdID+"\n", "", 1),
			wantStatus: http.StatusConflict,
		},
		{
			name:       "envelope naming another iCalendar version",
			value:      strings.Replace(valid, "VERSION:2.0", "VERSION:1.0", 1),
			wantStatus: http.StatusConflict,
		},
		{
			name: "VTIMEZONE with no observance",
			value: "BEGIN:VCALENDAR\nVERSION:2.0\nPRODID:" + testProdID +
				"\nBEGIN:VTIMEZONE\nTZID:America/Chicago\nEND:VTIMEZONE\nEND:VCALENDAR",
			wantStatus: http.StatusConflict,
		},
		{
			name:       "observance missing its offsets",
			value:      strings.Replace(valid, "TZOFFSETFROM:-0500\n", "", 1),
			wantStatus: http.StatusConflict,
		},
		{
			name:       "an unknown sub-component inside the VTIMEZONE",
			value:      strings.Replace(valid, "END:VTIMEZONE", "BEGIN:VALARM\nACTION:DISPLAY\nEND:VALARM\nEND:VTIMEZONE", 1),
			wantStatus: http.StatusConflict,
		},
		{
			name:       "malformed content",
			value:      "this is not a calendar",
			wantStatus: http.StatusConflict,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, _, user := calendarPropertyServer(store.Calendar{})
			body := `<?xml version="1.0" encoding="utf-8"?>
<d:propertyupdate xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:set><d:prop><cal:calendar-timezone>` + tc.value + `</cal:calendar-timezone></d:prop></d:set>
</d:propertyupdate>`
			req := httptest.NewRequest("PROPPATCH", "/dav/calendars/1/", strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Proppatch(rr, req)

			decodeMultistatus(t, rr).
				responseForHref(t, "/dav/calendars/1/").
				assertPropstatNames(t, tc.wantStatus, calQN("calendar-timezone"))
		})
	}
}

// Section 9.6: CALDAV:calendar-data is a REPORT selector, not a WebDAV
// property, so PROPFIND never returns its value. The PROPPATCH half is covered
// by TestRFC4791_ProtectedCalendarPropertiesRejectProppatch.
func TestRFC4791_CalendarDataIsNotReturnedByPropfind(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: store.Now()}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: map[string]*store.Event{
		"1:event": {CalendarID: 1, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "e"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	rr := httptest.NewRecorder()
	h.Propfind(rr, newCalendarPropfind(t, user, "/dav/calendars/1/event.ics", "cal:calendar-data", "d:getetag"))

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/event.ics")
	resp.assertPropstatNames(t, http.StatusNotFound, calQN("calendar-data"))
	resp.assertPropStatus(t, davQN("getetag"), http.StatusOK)

	// An allprop request must not smuggle it back in either.
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/event.ics", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()
	h.Propfind(rr, req)
	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/event.ics").
		assertPropAbsent(t, calQN("calendar-data"))
}
