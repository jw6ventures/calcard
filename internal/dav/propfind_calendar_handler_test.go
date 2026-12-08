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

func TestPropfindCalendarCollectionIncludesReportsAndSync(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work", CTag: 5, UpdatedAt: now}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "ICAL", ETag: "etag", LastModified: now},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	u := &store.User{ID: 1}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/2/", nil)
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/calendars/2/", "/dav/calendars/2/event.ics")

	collection := ms.responseForHref(t, "/dav/calendars/2/")
	if token := collection.assertPropStatus(t, davQN("sync-token"), http.StatusOK).Value(); token == "" {
		t.Error("DAV:sync-token is empty")
	}
	collection.assertPropValue(t, qn(nsCalendarServer, "getctag"), http.StatusOK, "5")
	collection.assertSupportedReports(t,
		calQN("calendar-multiget"),
		calQN("calendar-query"),
		calQN("free-busy-query"),
		davQN("sync-collection"),
		davQN("expand-property"),
		davQN("acl-principal-prop-set"),
		davQN("principal-match"),
		davQN("principal-property-search"),
	)

	event := ms.responseForHref(t, "/dav/calendars/2/event.ics")
	event.assertPropValue(t, davQN("getcontenttype"), http.StatusOK, "text/calendar; charset=utf-8")
}

func TestPropfindCalendarDepth0DoesNotListEvents(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work", CTag: 1, UpdatedAt: now}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "ICAL", ETag: "etag", LastModified: now},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	u := &store.User{ID: 1}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/2/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/2/")
}

func TestPropfindCalendarResourceReturnsProps(t *testing.T) {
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
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag1",
			},
		},
	}
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	h := &DavServer{store: &store.Store{
		Calendars: calRepo,
		Events:    eventRepo,
		Users:     &aclReportUserRepo{users: map[int64]store.User{user.ID: *user}},
	}}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/event.ics", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	ms := decodeMultistatus(t, rr)
	resp := ms.responseForHref(t, "/dav/calendars/1/event.ics")
	resp.assertPropValue(t, davQN("getetag"), http.StatusOK, `"etag1"`)
	resp.assertPropAbsent(t, calQN("calendar-data"))
	if body := rr.Body.String(); strings.Contains(body, "BEGIN:VEVENT") {
		t.Fatalf("PROPFIND must not expose calendar data, got %s", body)
	}
}

func TestPropfindRejectsAmbiguousCalendarSlug(t *testing.T) {
	slug := "work"
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 2, Name: "Work", Slug: &slug}, Editor: false},
			{Calendar: store.Calendar{ID: 2, UserID: 3, Name: "Work", Slug: &slug}, Editor: false},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/1", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, ACLEntries: aclRepo}}
	u := &store.User{ID: 1}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/work/", nil)
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusConflict {
		t.Fatalf("expected 409 for ambiguous calendar slug, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestPropfindCalendarPropRequestReturnsOnlyRequestedProperties(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 5, UserID: user.ID, Name: "Work"}, Editor: true},
		},
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: user.ID, Name: "Work"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"5:event": {
				CalendarID:   5,
				UID:          "event",
				ResourceName: "event",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-event",
			},
		},
	}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:event": {
				Token:          "opaquelocktoken:event",
				ResourcePath:   "/dav/calendars/5/event",
				UserID:         user.ID,
				LockScope:      "exclusive",
				LockType:       "write",
				Depth:          "0",
				TimeoutSeconds: 3600,
				ExpiresAt:      time.Now().Add(time.Hour),
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/5/event", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, Locks: lockRepo, ACLEntries: aclRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:getetag/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/5/event.ics", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/5/event.ics")
	resp.assertPropValue(t, davQN("getetag"), http.StatusOK, `"etag-event"`)
	resp.assertPropstatNames(t, http.StatusOK, davQN("getetag"))
	resp.assertNoPropstatWithStatus(t, http.StatusNotFound)
}

func TestPropfindIncludesSupportedCalendarComponentSet(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work", CTag: 5, UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	u := &store.User{ID: 1}

	// RFC 4791 §5.2.3 keeps the property out of DAV:allprop, so it is requested
	// by name here.
	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop><cal:supported-calendar-component-set/></d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/2/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/2/")
	resp.assertSupportedComponents(t, "VEVENT", "VTODO", "VJOURNAL", "VFREEBUSY")
}

func TestCalendarPropertiesIncludeLimits(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work", CTag: 5, UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	u := &store.User{ID: 1}

	// RFC 4791 §5.2.5 through §5.2.9 keep the limit properties out of
	// DAV:allprop, so they are requested by name.
	request := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:max-resource-size/>
    <cal:min-date-time/>
    <cal:max-date-time/>
    <cal:max-instances/>
    <cal:max-attendees-per-instance/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/2/", strings.NewReader(request))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/2/")
	resp.assertPropstatNames(t, http.StatusOK,
		calQN("max-resource-size"),
		calQN("min-date-time"),
		calQN("max-date-time"),
		calQN("max-instances"),
		calQN("max-attendees-per-instance"),
	)
}

func TestCalendarPropfindIncludesRequestedCalendarColor(t *testing.T) {
	now := store.Now()
	color := "#336699FF"
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work", Color: &color, CTag: 5, UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	u := &store.User{ID: 1}

	body := `<D:propfind xmlns:D="DAV:" xmlns:ical="http://apple.com/ns/ical/">
  <D:prop>
    <ical:calendar-color/>
  </D:prop>
</D:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/2/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/2/")
	resp.assertPropValue(t, qn(nsAppleICal, "calendar-color"), http.StatusOK, "#336699FF")
	resp.assertPropstatNames(t, http.StatusOK, qn(nsAppleICal, "calendar-color"))
}

func TestCalendarPropfindReturnsNotFoundForUnsetCalendarColor(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work", CTag: 5, UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	u := &store.User{ID: 1}

	body := `<D:propfind xmlns:D="DAV:" xmlns:ical="http://apple.com/ns/ical/">
  <D:prop>
    <ical:calendar-color/>
  </D:prop>
</D:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/2/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/2/")
	resp.assertPropValue(t, qn(nsAppleICal, "calendar-color"), http.StatusNotFound, "")
	resp.assertPropstatNames(t, http.StatusNotFound, qn(nsAppleICal, "calendar-color"))
	resp.assertNoPropstatWithStatus(t, http.StatusOK)
}

// A single PROPFIND mixing the DAV, CalDAV and calendarserver namespaces, as
// the clients CalCard targets send it. Every requested property must be served
// at 200 and none may land in a 404 propstat.
//
// This is a client-interoperability test, not an RFC 4791 one: CS:getctag is a
// calendarserver.org extension and DAV:sync-token is RFC 6578 §3, neither of
// which RFC 4791 defines. The CalDAV properties it names have their own
// coverage in rfc4791_compliance_test.go; what this pins is that the whole
// mixed set is answered in one propstat.
func TestCalendarCollectionServesClientDiscoveryProperties(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{
				ID:          1,
				UserID:      1,
				Name:        "My Calendar",
				Description: stringPtr("Test calendar"),
				UpdatedAt:   now,
				CTag:        42,
			}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:cs="http://calendarserver.org/ns/">
  <d:prop>
    <d:displayname/>
    <d:resourcetype/>
    <cs:getctag/>
    <d:sync-token/>
    <cal:calendar-description/>
    <cal:supported-calendar-component-set/>
    <d:supported-report-set/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")

	resp.assertPropstatNames(t, http.StatusOK,
		davQN("displayname"),
		davQN("resourcetype"),
		qn(nsCalendarServer, "getctag"),
		davQN("sync-token"),
		calQN("calendar-description"),
		calQN("supported-calendar-component-set"),
		davQN("supported-report-set"),
	)
	resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "My Calendar")
	resp.assertPropValue(t, calQN("calendar-description"), http.StatusOK, "Test calendar")
	resp.assertPropValue(t, qn(nsCalendarServer, "getctag"), http.StatusOK, "42")
	resp.assertPropChildNames(t, davQN("resourcetype"), davQN("collection"), calQN("calendar"))
	resp.assertSupportedComponents(t, "VEVENT", "VTODO", "VJOURNAL", "VFREEBUSY")
}
