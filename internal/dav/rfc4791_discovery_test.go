package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC4791_OptionsAdvertisesCalendarAccess(t *testing.T) {
	// §5.1 scopes the requirement to "any resource" that supports a calendar
	// property, report, method or privilege, so the calendar home, a calendar
	// collection and a calendar object resource all qualify -- the object
	// resource because DAV:supported-report-set advertises the calendaring
	// reports on it.
	paths := []string{"/dav/calendars/", "/dav/calendars/1/", "/dav/calendars/1/event.ics"}
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
			req := httptest.NewRequest(http.MethodOptions, path, nil)
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			// §5.1: the DAV header MUST carry "calendar-access" as a compliance class.
			assertHeaderToken(t, rr, "DAV", "calendar-access",
				"RFC 4791 §5.1 requires it on any resource supporting a calendar property, report, method or privilege")
			// §5.1: REPORT is required, and §5.3.1 makes MKCALENDAR a SHOULD.
			assertHeaderToken(t, rr, "Allow", "REPORT", "RFC 4791 §5.1 requires the calendaring reports")
			assertHeaderToken(t, rr, "Allow", "MKCALENDAR", "RFC 4791 §5.3.1 says a server SHOULD support MKCALENDAR")
		})
	}
}

// Section 6.2.1: calendar-home-set Property
func TestRFC4791_PrincipalHasCalendarHomeSet(t *testing.T) {
	h := &DavServer{}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:calendar-home-set/>
  </d:prop>
</d:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	homeSet := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/principals/1/").
		assertPropStatus(t, calQN("calendar-home-set"), http.StatusOK)

	assertSoleHref(t, homeSet, "/dav/calendars/")
}

// RFC 4791 Section 6.2.1: calendar-home-set is protected and SHOULD NOT appear in allprop
func TestRFC4791_PrincipalCalendarHomeSetNotInAllprop(t *testing.T) {
	h := &DavServer{}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/principals/1/").
		assertPropAbsent(t, calQN("calendar-home-set"))
}

// Section 6.2.1 applies to every principal response, including one reached as
// a member of the DAV root. Depth must not change DAV:allprop's property set.
func TestRFC4791_RootAllpropOmitsPrincipalCalendarHomeSet(t *testing.T) {
	h := &DavServer{}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	req := httptest.NewRequest("PROPFIND", "/dav/", nil)
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/principals/1/").
		assertPropAbsent(t, calQN("calendar-home-set"))
}

// CRITICAL: Calendar Discovery - RFC 4791 Section 6.2.1
// This is the primary way CalDAV clients discover available calendars
func TestRFC4791_CalendarHomeListsCalendars(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Work", UpdatedAt: now, CTag: 10}, Editor: true},
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Personal", UpdatedAt: now, CTag: 20}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	// RFC 4791 Section 6.2.1: PROPFIND on calendar-home-set with Depth: 1 lists calendars
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	// The birthday calendar is a always-present synthetic collection, so the
	// href set is the home, both real calendars, and it.
	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/calendars/", "/dav/calendars/-1/", "/dav/calendars/1/", "/dav/calendars/2/")

	for _, href := range []string{"/dav/calendars/1/", "/dav/calendars/2/"} {
		resp := ms.responseForHref(t, href)
		resp.assertPropChildNames(t, davQN("resourcetype"), davQN("collection"), calQN("calendar"))
	}
	ms.responseForHref(t, "/dav/calendars/1/").assertPropValue(t, davQN("displayname"), http.StatusOK, "Work")
	ms.responseForHref(t, "/dav/calendars/2/").assertPropValue(t, davQN("displayname"), http.StatusOK, "Personal")

	// The home itself is an ordinary collection, not a calendar collection.
	ms.responseForHref(t, "/dav/calendars/").assertPropChildNames(t, davQN("resourcetype"), davQN("collection"))
}

// Test that empty calendar-home-set returns no calendars (not an error)
func TestRFC4791_EmptyCalendarHomeReturnsNoCalendars(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{}, // No calendars
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	// A user with no calendars still sees the home plus the synthetic birthday
	// calendar, and nothing else.
	decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/", "/dav/calendars/-1/")
}

// Test Depth: 0 on calendar home (should only return the home collection, not the calendars)
func TestRFC4791_CalendarHomeDepthZero(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Work", UpdatedAt: now}, Editor: true},
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Personal", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/")
}

// RFC 4791 Section 6.2.1: calendar-home-set discovery. The preceding
// DAV:current-user-principal step is RFC 5397 and lives in rfc5397_principal_test.go.
func TestRFC4791_CalendarDiscoverySequence(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Work", UpdatedAt: now, CTag: 10}, Editor: true},
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Home", UpdatedAt: now, CTag: 20}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	// Step 2: PROPFIND on principal to get calendar-home-set (RFC 4791 Section 6.2.1)
	t.Run("Step2_DiscoverCalendarHome", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:calendar-home-set/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		homeSet := decodeMultistatus(t, rr).
			responseForHref(t, "/dav/principals/1/").
			assertPropStatus(t, calQN("calendar-home-set"), http.StatusOK)
		assertSoleHref(t, homeSet, "/dav/calendars/")
	})

	// Step 3: PROPFIND on calendar home with Depth: 1 to list calendars (RFC 4918)
	t.Run("Step3_ListCalendars", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:cs="http://calendarserver.org/ns/">
  <d:prop>
    <d:displayname/>
    <d:resourcetype/>
    <cs:getctag/>
    <cal:supported-calendar-component-set/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/calendars/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		ms := decodeMultistatus(t, rr)
		ms.assertHrefs(t, "/dav/calendars/", "/dav/calendars/-1/", "/dav/calendars/1/", "/dav/calendars/2/")

		for href, name := range map[string]string{"/dav/calendars/1/": "Work", "/dav/calendars/2/": "Home"} {
			resp := ms.responseForHref(t, href)
			resp.assertPropValue(t, davQN("displayname"), http.StatusOK, name)
			resp.assertPropChildNames(t, davQN("resourcetype"), davQN("collection"), calQN("calendar"))
		}
	})

	t.Run("Step4_AccessIndividualCalendar", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/1/")
	})

}

// Section 9: XML Namespace Compliance
func TestRFC4791_XMLNamespacesCorrect(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: store.Now()}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop><cal:supported-calendar-component-set/><d:resourcetype/></d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	// decodeMultistatus resolves every prefix against its declared namespace URI
	// and fails the test on an undeclared one, so properties answering to their
	// DAV: and CalDAV QNames prove both namespaces were declared correctly.
	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
	resp.assertPropStatus(t, calQN("supported-calendar-component-set"), http.StatusOK)
	resp.assertPropStatus(t, davQN("resourcetype"), http.StatusOK)
}
