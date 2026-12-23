package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestPropfindRootIncludesPrincipalAndHomes(t *testing.T) {
	h := &DavServer{}
	u := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	req := httptest.NewRequest("PROPFIND", "/dav", nil)
	req = req.WithContext(auth.WithUser(req.Context(), u))
	req.Header.Set("Depth", "1")
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/", "/dav/calendars/", "/dav/addressbooks/", "/dav/principals/1/")

	principal := ms.responseForHref(t, "/dav/principals/1/")
	principal.assertPropAbsent(t, calQN("calendar-home-set"))
	principal.assertPropAbsent(t, qn(nsCardDAV, "addressbook-home-set"))
}

func TestPropfindPrincipalsDepth0OmitsUserPrincipal(t *testing.T) {
	h := &DavServer{}
	u := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	req := httptest.NewRequest("PROPFIND", "/dav/principals", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t, "/dav/principals/")
}

func TestPropfindCalendarsRootListsCollections(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "One"}},
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Two"}},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	u := &store.User{ID: 1}
	req := httptest.NewRequest("PROPFIND", "/dav/calendars", nil)
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t,
		"/dav/calendars/",
		birthdayCalendarHref(),
		"/dav/calendars/1/",
		"/dav/calendars/2/",
	)
}

func TestPrincipalResponsesRejectsOtherPrincipal(t *testing.T) {
	h := &DavServer{}
	_, err := h.principalResponses(context.Background(), "/dav/principals/999", "0", &store.User{ID: 1})
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestCdataStringEmptySkipsEncoding(t *testing.T) {
	var buf strings.Builder
	enc := xml.NewEncoder(&buf)
	if err := cdataString("").MarshalXML(enc, xml.StartElement{Name: xml.Name{Local: "card:address-data"}}); err != nil {
		t.Fatalf("MarshalXML returned error: %v", err)
	}
	enc.Flush()
	if buf.Len() != 0 {
		t.Fatalf("expected no output for empty cdataString, got %q", buf.String())
	}
}

func TestPropfindRequiresUser(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("PROPFIND", "/dav", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}
}

func TestPropfindUnsupportedPathReturnsNotFound(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("PROPFIND", "/invalid", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestPropfindGenericCollectionReportsUnsupportedRequestedPropertiesAs404(t *testing.T) {
	h := &DavServer{store: &store.Store{}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <c:calendar-home-set/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1, PrimaryEmail: "owner@example.com"}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/addressbooks/")
	resp.assertPropstatNames(t, http.StatusNotFound, calQN("calendar-home-set"))
	resp.assertNoPropstatWithStatus(t, http.StatusOK)
}

func TestPropfindCollectionPropRequestsReportUnsupportedProperties(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

	t.Run("positive_supported_addressbook_property_only", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:displayname/>
  </d:prop>
</d:propfind>`
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/addressbooks/5/")
		resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "Contacts")
		resp.assertPropstatNames(t, http.StatusOK, davQN("displayname"))
		resp.assertNoPropstatWithStatus(t, http.StatusNotFound)
	})

	t.Run("negative_unsupported_addressbook_property_returns_404", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:principal-URL/>
  </d:prop>
</d:propfind>`
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/addressbooks/5/")
		resp.assertPropstatNames(t, http.StatusNotFound, davQN("principal-URL"))
		resp.assertNoPropstatWithStatus(t, http.StatusOK)
	})
}

func TestPropfindPrincipalUnsupportedPropertyReturns404(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	h := &DavServer{store: &store.Store{}}

	t.Run("positive_supported_principal_property_only", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:principal-URL/>
  </d:prop>
</d:propfind>`
		req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/principals/1/")
		resp.assertPropHrefs(t, davQN("principal-URL"), "/dav/principals/1/")
		resp.assertPropstatNames(t, http.StatusOK, davQN("principal-URL"))
		resp.assertNoPropstatWithStatus(t, http.StatusNotFound)
	})

	t.Run("negative_unsupported_principal_property_returns_404", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <c:calendar-description/>
  </d:prop>
</d:propfind>`
		req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/principals/1/")
		resp.assertPropstatNames(t, http.StatusNotFound, calQN("calendar-description"))
		resp.assertNoPropstatWithStatus(t, http.StatusOK)
	})
}

func TestPropfindParsesRequestBody(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	u := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propfind xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop>
    <D:displayname/>
    <D:resourcetype/>
  </D:prop>
</D:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/2/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/2/")
	resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "Work")
	resp.assertPropstatNames(t, http.StatusOK, davQN("displayname"), davQN("resourcetype"))
}

func TestPropfindParsesChunkedRequestBody(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	u := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<D:propfind xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop>
    <D:displayname/>
    <D:resourcetype/>
  </D:prop>
</D:propfind>`

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/2/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req.ContentLength = -1
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/2/")
	resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "Work")
	resp.assertPropstatNames(t, http.StatusOK, davQN("displayname"), davQN("resourcetype"))
}

func TestPropfindMalformedXMLReturns400(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("PROPFIND", "/dav/", strings.NewReader("<not-xml"))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("PROPFIND with malformed XML = %d, want 400: %s", rr.Code, rr.Body.String())
	}
}

func TestPropfindDepthHandling(t *testing.T) {
	disabledCfg := &config.Config{}
	enabledCfg := &config.Config{}
	enabledCfg.DAV.PropfindInfinityEnabled = true

	tests := []struct {
		name     string
		cfg      *config.Config
		depth    string
		setDepth bool
		want     int
	}{
		{name: "explicit infinity served by default", depth: "infinity", setDepth: true, want: http.StatusMultiStatus},
		{name: "missing depth means infinity", setDepth: false, want: http.StatusMultiStatus},
		{name: "explicit infinity served when enabled", cfg: enabledCfg, depth: "infinity", setDepth: true, want: http.StatusMultiStatus},
		{name: "explicit infinity refused when disabled", cfg: disabledCfg, depth: "infinity", setDepth: true, want: http.StatusForbidden},
		{name: "missing depth refused when disabled", cfg: disabledCfg, setDepth: false, want: http.StatusForbidden},
		{name: "capitalised infinity served by default", depth: "Infinity", setDepth: true, want: http.StatusMultiStatus},
		{name: "upper-case infinity refused when disabled", cfg: disabledCfg, depth: "INFINITY", setDepth: true, want: http.StatusForbidden},
		{name: "invalid depth", depth: "2", setDepth: true, want: http.StatusBadRequest},
		{name: "misspelt infinity", depth: "infinite", setDepth: true, want: http.StatusBadRequest},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := &DavServer{cfg: tc.cfg}
			req := httptest.NewRequest("PROPFIND", "/dav/", nil)
			if tc.setDepth {
				req.Header.Set("Depth", tc.depth)
			}
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code != tc.want {
				t.Fatalf("PROPFIND depth=%q = %d, want %d: %s", tc.depth, rr.Code, tc.want, rr.Body.String())
			}
			if tc.want == http.StatusForbidden && !strings.Contains(rr.Body.String(), "propfind-finite-depth") {
				t.Fatalf("PROPFIND infinity refusal missing propfind-finite-depth precondition: %s", rr.Body.String())
			}
		})
	}
}

func TestPropfindDepthInfinityListsCollectionsAndResources(t *testing.T) {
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
	contactRepo := &fakeContactRepo{}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, Contacts: contactRepo}}
	u := &store.User{ID: 1}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	req.Header.Set("Depth", "infinity")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t,
		"/dav/calendars/",
		birthdayCalendarHref(),
		"/dav/calendars/2/",
		"/dav/calendars/2/event.ics",
	)
}
