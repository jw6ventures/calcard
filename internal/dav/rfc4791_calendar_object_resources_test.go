package dav

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Section 5.3.2: a PUT to an unmapped URI inside a calendar collection creates
// a new calendar object resource. Conditional-request handling is RFC 9110
// §13.1 and lives in http_semantics_test.go; this is the unconditional case
// §5.3.2 itself describes.
func TestRFC4791_PutCreatesCalendarObjectAtUnmappedURI(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("new-event"))
	req := newCalendarPutRequest("/dav/calendars/1/new-event.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT to an unmapped URI = %d, want 201 Created (RFC 4791 §5.3.2); body: %s", rr.Code, rr.Body.String())
	}
	stored, ok := eventRepo.events["1:new-event"]
	if !ok {
		t.Fatalf("PUT reported 201 but stored no resource; the repository holds %d events", len(eventRepo.events))
	}
	if stored.RawICAL != icalData {
		t.Errorf("stored octets = %q, want the submitted %q", stored.RawICAL, icalData)
	}
}

// Section 5.3.4: a server SHOULD return a strong ETag from a PUT whose
// submitted octets it stores unchanged.
//
// The requirement is conditional, so the condition is asserted rather than
// assumed: the PUT succeeded, and what the repository now holds is octet for
// octet what was sent. Without those, a response that failed and happened to
// carry a quoted ETag satisfies the header checks. Strength is asserted too —
// §5.3.4 asks for a strong entity tag, and RFC 9110 §8.8.3 makes "W/" the
// spelling of a weak one.
func TestRFC4791_PutReturnsETagHeader(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("test"))
	req := newCalendarPutRequest("/dav/calendars/1/test.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT to an unmapped URI = %d, want 201 Created; body: %s", rr.Code, rr.Body.String())
	}
	stored, ok := eventRepo.events["1:test"]
	if !ok {
		t.Fatalf("PUT reported 201 but stored no resource; the repository holds %d events", len(eventRepo.events))
	}
	if stored.RawICAL != icalData {
		t.Fatalf("stored octets = %q, want the submitted %q; §5.3.4 conditions its ETag on the two being identical",
			stored.RawICAL, icalData)
	}

	assertStrongETag(t, rr.Header().Get("ETag"),
		"RFC 4791 §5.3.4 says a server SHOULD return a strong ETag from a PUT that stores the submitted octets unchanged")
}

// CalCard advertises VTODO in supported-calendar-component-set, so §5.2.3
// requires it to be usable rather than rejected as an unsupported component.
func TestRFC4791_VTODOComponentSupport(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	todoData := buildCalendarObject(buildVTodo("task1", "SUMMARY:Buy milk"))
	req := newCalendarPutRequest("/dav/calendars/1/task1.ics", strings.NewReader(todoData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("PUT of the advertised VTODO component = %d, want 201 Created: %s", rr.Code, rr.Body.String())
	}
}

// CalCard advertises VJOURNAL in supported-calendar-component-set, so §5.2.3
// requires it to be usable rather than rejected as an unsupported component.
func TestRFC4791_VJOURNALComponentSupport(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	journalData := buildCalendarObject(buildVJournal("journal1", "SUMMARY:Today's notes"))
	req := newCalendarPutRequest("/dav/calendars/1/journal1.ics", strings.NewReader(journalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("PUT of the advertised VJOURNAL component = %d, want 201 Created: %s", rr.Code, rr.Body.String())
	}
}

// RFC 4791 constrains the contents of a calendar object resource, never its
// URI. A ".ics" suffix is a client convention, so a resource stored without one
// must round-trip like any other.
func TestRFC4791_CalendarObjectResourceNameNeedsNoExtension(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("test"))

	req := newCalendarPutRequest("/dav/calendars/1/event-no-extension", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT to an extensionless resource name = %d, want 201 Created; body: %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/dav/calendars/1/event-no-extension", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("GET of an extensionless resource name = %d, want 200 OK", rr.Code)
	}
	if rr.Body.String() != icalData {
		t.Errorf("GET returned %q, want the stored octets %q", rr.Body.String(), icalData)
	}
}

// Section 4.1: Recurrence set with same UID in a single resource is allowed
func TestRFC4791_PutWithRecurrenceSetSameUIDAccepted(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(
		buildVEvent("recurring", "DTSTART:20240101T100000Z", "RRULE:FREQ=DAILY;COUNT=2"),
		buildVEvent("recurring", "DTSTART:20240102T100000Z",
			"RECURRENCE-ID:20240102T100000Z", "SUMMARY:Override"))
	req := newCalendarPutRequest("/dav/calendars/1/recurring.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("RFC 4791 §4.1: PUT of a recurrence set to an unmapped resource name = %d, want 201 Created; body: %s", rr.Code, rr.Body.String())
	}
}

// Section 5.3.2: a PUT/GET round trip preserves the submitted calendar
// component type and UID.
func TestRFC4791_PutPreservesComponentType(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	todoData := buildCalendarObject(buildVTodo("task1", "SUMMARY:Task"))
	req := newCalendarPutRequest("/dav/calendars/1/task1.ics", strings.NewReader(todoData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT failed: %d", rr.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/dav/calendars/1/task1.ics", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	respBody := rr.Body.String()
	if !strings.Contains(respBody, "VTODO") {
		t.Error("PUT/GET round trip did not preserve the VTODO component type")
	}
	if !strings.Contains(respBody, "UID:task1") {
		t.Error("PUT/GET round trip did not preserve the UID")
	}
}

// Section 7: the calendaring reports are advertised in DAV:supported-report-set
// on calendar object resources, not only on calendar collections, and every
// report advertised there works. free-busy-query is absent because §7.10 makes
// it a 403 on an object resource, and sync-collection is a collection
// report.
func TestRFC4791_CalendarObjectResourceSupportedReportSet(t *testing.T) {
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	newServer := func() (*DavServer, *store.User) {
		calRepo := &fakeCalendarRepo{
			accessible: []store.CalendarAccess{
				{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: store.Now()}, Editor: true},
			},
		}
		eventRepo := &fakeEventRepo{events: map[string]*store.Event{
			"1:event": {
				CalendarID:   1,
				UID:          "event",
				ResourceName: "event",
				RawICAL:      buildCalendarObject(buildVEvent("event", "SUMMARY:Standup")),
				ETag:         "e",
				DTStart:      &start,
				DTEnd:        &end,
			},
		}}
		user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
		return &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    eventRepo,
			Users:     &aclReportUserRepo{users: map[int64]store.User{user.ID: *user}},
		}}, user
	}

	// Each advertised report is paired with a body targeting the object resource
	// and the multistatus a working implementation returns, so a report that
	// gains an advertisement without gaining an entry fails the exactness check
	// below.
	type reportCase struct {
		body  string
		check func(t *testing.T, ms davMultistatus)
	}
	const objectHref = "/dav/calendars/1/event.ics"
	const principalHref = "/dav/principals/1/"
	cases := map[xml.Name]reportCase{
		calQN("calendar-query"): {
			body: `<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` +
				`<D:prop><D:getetag/></D:prop><C:filter><C:comp-filter name="VCALENDAR">` +
				`<C:comp-filter name="VEVENT"/></C:comp-filter></C:filter></C:calendar-query>`,
			check: func(t *testing.T, ms davMultistatus) {
				ms.assertHrefs(t, objectHref)
				ms.responseForHref(t, objectHref).assertPropStatus(t, davQN("getetag"), http.StatusOK)
			},
		},
		calQN("calendar-multiget"): {
			body: `<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` +
				`<D:prop><D:getetag/></D:prop><D:href>` + objectHref + `</D:href></C:calendar-multiget>`,
			check: func(t *testing.T, ms davMultistatus) {
				ms.assertHrefs(t, objectHref)
				ms.responseForHref(t, objectHref).assertPropStatus(t, davQN("getetag"), http.StatusOK)
			},
		},
		davQN("expand-property"): {
			body: `<D:expand-property xmlns:D="DAV:">` +
				`<D:property name="current-user-principal" namespace="DAV:">` +
				`<D:property name="displayname" namespace="DAV:"/>` +
				`</D:property></D:expand-property>`,
			check: func(t *testing.T, ms davMultistatus) {
				ms.assertHrefs(t, objectHref)
				ms.responseForHref(t, objectHref).
					assertPropstatNames(t, http.StatusNotFound, davQN("current-user-principal"))
			},
		},
		davQN("acl-principal-prop-set"): {
			body: `<D:acl-principal-prop-set xmlns:D="DAV:">` +
				`<D:prop><D:displayname/></D:prop></D:acl-principal-prop-set>`,
			check: func(t *testing.T, ms davMultistatus) {
				ms.assertHrefs(t, principalHref)
				ms.responseForHref(t, principalHref).assertPropStatus(t, davQN("displayname"), http.StatusOK)
			},
		},
		davQN("principal-property-search"): {
			body: `<D:principal-property-search xmlns:D="DAV:"><D:property-search>` +
				`<D:prop><D:displayname/></D:prop><D:match>owner</D:match></D:property-search>` +
				`<D:apply-to-principal-collection-set/></D:principal-property-search>`,
			check: func(t *testing.T, ms davMultistatus) { ms.assertHrefs(t, principalHref) },
		},
	}

	h, user := newServer()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, newCalendarPropfind(t, user, objectHref, "d:supported-report-set"))
	advertised := decodeMultistatus(t, rr).responseForHref(t, objectHref).supportedReports(t)

	known := make([]xml.Name, 0, len(cases))
	for name := range cases {
		known = append(known, name)
	}
	if qnList(advertised) != qnList(known) {
		t.Fatalf("calendar object supported-report-set advertises %s, but this test can exercise %s", qnList(advertised), qnList(known))
	}

	for _, name := range advertised {
		t.Run(name.Local, func(t *testing.T) {
			h, user := newServer()
			rr := serveDirectAs(h, user, "REPORT", objectHref, "", cases[name].body)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("%s on a calendar object resource = %d, want 207; body: %s", qnString(name), rr.Code, rr.Body.String())
			}
			cases[name].check(t, decodeMultistatus(t, rr))
		})
	}
}

// "Repeats weekly, no end date" is the default recurring shape iOS Calendar,
// Thunderbird, Evolution and DAVx5 all emit, so refusing every rule without a
// COUNT or UNTIL makes the server unusable with them. CALDAV:max-instances is
// measured over a year for such a rule instead of over a set that never ends.
func TestRFC4791_PutAcceptsUnboundedCalendarRecurrence(t *testing.T) {
	for _, tt := range []struct {
		name  string
		rrule string
	}{
		{name: "unbounded daily", rrule: "RRULE:FREQ=DAILY"},
		{name: "unbounded weekly", rrule: "RRULE:FREQ=WEEKLY"},
		{name: "unbounded weekly on weekdays", rrule: "RRULE:FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR"},
		{name: "unbounded monthly", rrule: "RRULE:FREQ=MONTHLY;BYMONTHDAY=15"},
		{name: "unbounded yearly", rrule: "RRULE:FREQ=YEARLY"},
		{name: "unbounded every other day", rrule: "RRULE:FREQ=DAILY;INTERVAL=2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{
				accessible: []store.CalendarAccess{
					{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
				},
			}
			eventRepo := &fakeEventRepo{}
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

			icalData := buildCalendarObject(buildVEvent("unbounded",
				"DTSTART:20240101T090000Z", "DTEND:20240101T100000Z", tt.rrule))
			req := newCalendarPutRequest("/dav/calendars/1/unbounded.ics", strings.NewReader(icalData))
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code != http.StatusCreated && rr.Code != http.StatusNoContent {
				t.Fatalf("%s was refused: status = %d, body: %s", tt.rrule, rr.Code, rr.Body.String())
			}
		})
	}
}
