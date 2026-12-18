package dav

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestBirthdayCalendarGeneration(t *testing.T) {
	now := time.Now()
	birthday1 := time.Date(1990, 5, 15, 0, 0, 0, 0, time.UTC)
	birthday2 := time.Date(2000, 12, 25, 0, 0, 0, 0, time.UTC)
	birthdayNoYear := time.Date(1, 3, 10, 0, 0, 0, 0, time.UTC)

	name1 := "John Doe"
	name2 := "Jane Smith"
	name3 := "Bob Johnson"

	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"1:contact1": {
				AddressBookID: 1,
				UID:           "contact1",
				DisplayName:   &name1,
				Birthday:      &birthday1,
				LastModified:  now,
			},
			"1:contact2": {
				AddressBookID: 1,
				UID:           "contact2",
				DisplayName:   &name2,
				Birthday:      &birthday2,
				LastModified:  now,
			},
			"1:contact3": {
				AddressBookID: 1,
				UID:           "contact3",
				DisplayName:   &name3,
				Birthday:      &birthdayNoYear,
				LastModified:  now,
			},
			"1:contact4": {
				AddressBookID: 1,
				UID:           "contact4",
				DisplayName:   &name1,
				Birthday:      nil,
			},
		},
	}
	h := &DavServer{
		store: &store.Store{Contacts: contactRepo},
	}

	events, err := h.generateBirthdayEvents(context.Background(), 1)
	if err != nil {
		t.Fatalf("generateBirthdayEvents returned error: %v", err)
	}

	if len(events) != 3 {
		t.Fatalf("expected 3 events, got %d", len(events))
	}

	// Each birthday event has a birthday- UID, a yearly recurrence and
	// transparent time.
	for _, ev := range events {
		if !strings.HasPrefix(ev.UID, "birthday-") {
			t.Errorf("expected birthday event UID to start with 'birthday-', got %q", ev.UID)
		}
		if !strings.Contains(ev.RawICAL, "RRULE:FREQ=YEARLY") {
			t.Errorf("expected birthday event to have yearly recurrence")
		}
		if !strings.Contains(ev.RawICAL, "TRANSP:TRANSPARENT") {
			t.Errorf("expected birthday event to be transparent (free time)")
		}
	}
}

func TestBirthdayCalendarReadOnly(t *testing.T) {
	cfg := &config.Config{}
	h := NewDavServer(Options{Config: cfg, Store: &store.Store{}})
	user := &store.User{ID: 1, PrimaryEmail: "test@example.com"}

	tests := []struct {
		method string
		path   string
	}{
		{method: http.MethodPut, path: "/dav/calendars/-1/test.ics"},
		{method: http.MethodDelete, path: "/dav/calendars/-1/test.ics"},
		{method: "MKCOL", path: "/dav/calendars/-1/"},
		{method: "MKCALENDAR", path: "/dav/calendars/-1/"},
		{method: "LOCK", path: "/dav/calendars/-1/test.ics"},
		{method: "UNLOCK", path: "/dav/calendars/-1/test.ics"},
		{method: "ACL", path: "/dav/calendars/-1/"},
		{method: "COPY", path: "/dav/calendars/-1/test.ics"},
		{method: "MOVE", path: "/dav/calendars/-1/test.ics"},
	}
	for _, tc := range tests {
		t.Run(tc.method, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			req = req.WithContext(auth.WithUser(req.Context(), user))
			if tc.method == "COPY" || tc.method == "MOVE" {
				req.Header.Set("Destination", "/dav/calendars/2/test.ics")
			}
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code != http.StatusForbidden {
				t.Fatalf("expected %s on birthday calendar to return 403, got %d: %s", tc.method, rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "read-only") {
				t.Fatalf("expected error message to mention read-only, got %q", rr.Body.String())
			}
		})
	}
}

func TestBirthdayCalendarMutationRequiresAuthentication(t *testing.T) {
	h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
	req := httptest.NewRequest(http.MethodPut, "/dav/calendars/-1/test.ics", nil)
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated birthday mutation = %d, want 401: %s", rr.Code, rr.Body.String())
	}
}

func TestBirthdayCalendarNumericAliasesAreReadOnly(t *testing.T) {
	h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
	user := &store.User{ID: 1, PrimaryEmail: "test@example.com"}

	for _, path := range []string{
		"/dav/calendars/-01/event.ics",
		"/dav/calendars/-0001/",
	} {
		req := httptest.NewRequest(http.MethodPut, path, nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusForbidden {
			t.Fatalf("PUT %s = %d, want 403: %s", path, rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "read-only") {
			t.Fatalf("PUT %s did not report the birthday calendar as read-only: %q", path, rr.Body.String())
		}
	}
}

func TestBirthdayCalendarProppatchReturnsForbiddenMultistatus(t *testing.T) {
	h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
	user := &store.User{ID: 1, PrimaryEmail: "test@example.com"}
	body := `<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:set>
    <D:prop>
      <D:displayname>Renamed birthdays</D:displayname>
      <C:calendar-description>Changed description</C:calendar-description>
    </D:prop>
  </D:set>
</D:propertyupdate>`

	for _, path := range []string{"/dav/calendars/-1/", "/dav/calendars/-01/"} {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest("PROPPATCH", path, strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("PROPPATCH %s = %d, want 207: %s", path, rr.Code, rr.Body.String())
			}
			if contentType := rr.Header().Get("Content-Type"); !strings.Contains(contentType, "application/xml") {
				t.Fatalf("PROPPATCH %s content type = %q, want application/xml", path, contentType)
			}
			responseBody := rr.Body.String()
			for _, want := range []string{"403 Forbidden", "<d:displayname", "<cal:calendar-description"} {
				if !strings.Contains(responseBody, want) {
					t.Fatalf("PROPPATCH %s response missing %q: %s", path, want, responseBody)
				}
			}
		})
	}
}

func TestReportUnknownBirthdayReportReturns403(t *testing.T) {
	contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
	h := &DavServer{store: &store.Store{Contacts: contactRepo}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0"?><x:bogus-report xmlns:x="urn:example:bogus"/>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/-1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, davQN("supported-report"))
}

func TestBirthdayEventsUseStableDTStampAndSummary(t *testing.T) {
	lastMod := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	name := "John Doe"
	birthday := time.Date(1990, 5, 15, 0, 0, 0, 0, time.UTC)
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"1:c1": {AddressBookID: 1, UID: "c1", DisplayName: &name, Birthday: &birthday, LastModified: lastMod},
		},
	}
	h := &DavServer{store: &store.Store{Contacts: contactRepo}}

	events, err := h.generateBirthdayEvents(context.Background(), 1)
	if err != nil {
		t.Fatalf("generateBirthdayEvents returned error: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if !strings.Contains(events[0].RawICAL, "DTSTAMP:20260102T030405Z") {
		t.Errorf("DTSTAMP must derive from the contact's LastModified, got: %s", events[0].RawICAL)
	}
	if strings.Contains(events[0].RawICAL, "turning") {
		t.Errorf("summary must not bake an age into a yearly recurring event, got: %s", events[0].RawICAL)
	}

	again, err := h.generateBirthdayEvents(context.Background(), 1)
	if err != nil {
		t.Fatalf("generateBirthdayEvents returned error: %v", err)
	}
	if again[0].ETag != events[0].ETag {
		t.Errorf("birthday event ETag must be stable across requests: %q != %q", again[0].ETag, events[0].ETag)
	}
}

// A contact whose FN holds no name is "Unknown" in its birthday's summary, as
// one with no FN is, rather than "🎂 's Birthday".
func TestBirthdayEventOfANamelessContactSaysUnknown(t *testing.T) {
	birthday := time.Date(1990, 5, 15, 0, 0, 0, 0, time.UTC)
	empty, blank := "", "  \t"
	for name, displayName := range map[string]*string{"no FN": nil, "empty FN": &empty, "blank FN": &blank} {
		t.Run(name, func(t *testing.T) {
			event, ok := birthdayEventFor(store.Contact{AddressBookID: 1, UID: "c1", DisplayName: displayName, Birthday: &birthday}, 2026)
			if !ok {
				t.Fatal("no birthday event generated")
			}
			if event.Summary == nil || *event.Summary != "🎂 Unknown's Birthday" {
				t.Errorf("summary = %v, want 🎂 Unknown's Birthday", event.Summary)
			}
			if !strings.Contains(event.RawICAL, "SUMMARY:🎂 Unknown's Birthday\r\n") {
				t.Errorf("event lacks the fallback summary:\n%s", event.RawICAL)
			}
		})
	}
}
