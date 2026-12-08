package dav

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Sections 6.1.1 and 7.10: CALDAV:read-free-busy authorizes free-busy-query.
func TestRFC4791_ReadFreeBusyPrivilege(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav">
  <C:time-range start="20240601T000000Z" end="20240630T235959Z"/>
</C:free-busy-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("free-busy-query with read-free-busy = %d, want 200 OK (RFC 4791 §§6.1.1, 7.10)", rr.Code)
	}
	assertMediaType(t, rr, "text/calendar")
}

// RFC 3744 §5.4 current-user-privilege-set reports the CalDAV privilege
// defined by RFC 4791 §6.1.1.
func TestRFC4791_CurrentUserPrivilegeSetIncludesReadFreeBusy(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: false},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	propBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <d:current-user-privilege-set/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	// §6.1: read-free-busy is granted in its own right, not only as part of the
	// DAV:read aggregate, so it must appear as a privilege of the collection.
	// This is membership only; the aggregation requirement is a separate
	// property, asserted by the test below.
	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
	resp.assertHasPrivilege(t, calQN("read-free-busy"))
	resp.assertHasPrivilege(t, davQN("read"))
}

// Section 6.1.1: "The CALDAV:read-free-busy privilege MUST be aggregated in the
// DAV:read privilege".
func TestRFC4791_SupportedPrivilegeSet_ReadFreeBusyAggregatedUnderRead(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: false},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	propBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:supported-privilege-set/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
	resp.assertSupportedPrivileges(t,
		"{DAV:}all",
		"{DAV:}all/{DAV:}read",
		"{DAV:}all/{DAV:}read-acl",
		"{DAV:}all/{DAV:}read/{DAV:}read-current-user-privilege-set",
		"{DAV:}all/{DAV:}read/{urn:ietf:params:xml:ns:caldav}read-free-busy",
		"{DAV:}all/{DAV:}write",
		"{DAV:}all/{DAV:}write-acl",
		"{DAV:}all/{DAV:}unlock",
		"{DAV:}all/{DAV:}write/{DAV:}bind",
		"{DAV:}all/{DAV:}write/{DAV:}unbind",
		"{DAV:}all/{DAV:}write/{DAV:}write-content",
		"{DAV:}all/{DAV:}write/{DAV:}write-properties",
	)
}

func TestRFC4791_ReadFreeBusyPrivilegeIsSupportedOnOrdinaryAndObjectResources(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true}},
	}
	eventRepo := &fakeEventRepo{events: map[string]*store.Event{
		"1:event": {CalendarID: 1, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "etag"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}
	body := `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:prop><D:supported-privilege-set/></D:prop></D:propfind>`

	for _, href := range []string{"/dav/", "/dav/calendars/1/event.ics"} {
		t.Run(href, func(t *testing.T) {
			req := httptest.NewRequest("PROPFIND", href, strings.NewReader(body))
			req.Header.Set("Depth", "0")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			privileges := decodeMultistatus(t, rr).responseForHref(t, href).supportedPrivileges(t)
			want := "{DAV:}all/{DAV:}read/{urn:ietf:params:xml:ns:caldav}read-free-busy"
			if !slices.Contains(privileges, want) {
				t.Fatalf("supported privileges on %s missing %s: %#v", href, want, privileges)
			}
		})
	}
}

// Sections 6.1.1 and 7.10: free-busy-query authorization must align with the
// advertised privilege.
func TestRFC4791_ReadFreeBusyPrivilegeEnforcedForReports(t *testing.T) {
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			// Shared calendar with limited privileges (read-free-busy but not full read).
			{
				Calendar:   store.Calendar{ID: 1, UserID: 9, Name: "Test", UpdatedAt: store.Now()},
				Shared:     true,
				Editor:     false,
				Privileges: store.CalendarPrivileges{ReadFreeBusy: true},
			},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {
				CalendarID: 1,
				UID:        "event",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
				DTStart:    &start,
				DTEnd:      &end,
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	freeBusyBody := `<?xml version="1.0" encoding="utf-8" ?>
<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav">
  <C:time-range start="20240601T000000Z" end="20240630T235959Z"/>
</C:free-busy-query>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(freeBusyBody))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("free-busy-query must succeed with read-free-busy, got %d", rr.Code)
	}

	queryBody := `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/></D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT"/>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`
	req = httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(queryBody))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("calendar-query with only read-free-busy = %d, want 403 Forbidden", rr.Code)
	}

	multigetBody := `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/></D:prop>
  <D:href>/dav/calendars/1/event.ics</D:href>
</C:calendar-multiget>`
	req = httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(multigetBody))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("calendar-multiget with only read-free-busy = %d, want 403 Forbidden", rr.Code)
	}
}
