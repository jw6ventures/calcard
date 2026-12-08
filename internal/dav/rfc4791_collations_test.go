package dav

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Section 7.8.7 (CALDAV:supported-collation): a calendar-query naming a
// collation the server does not implement is refused, rather than answered by
// matching under a different one. §1.3 makes it a 403: resubmitting the same
// request cannot make an unimplemented collation work.
func TestRFC4791_CalendarQueryRejectsUnsupportedCollation(t *testing.T) {
	body := func(collation string) string {
		return `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/></D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT">
        <C:prop-filter name="SUMMARY">
          <C:text-match collation="` + collation + `">standup</C:text-match>
        </C:prop-filter>
      </C:comp-filter>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`
	}

	newServer := func() *DavServer {
		return &DavServer{store: &store.Store{
			Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{
				{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
			}},
			Events: &fakeEventRepo{events: map[string]*store.Event{
				"1:standup": {CalendarID: 1, UID: "standup", ResourceName: "standup", ETag: "etag",
					RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:standup\r\nSUMMARY:Standup\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"},
			}},
		}}
	}
	user := &store.User{ID: 1}

	// A wildcard is refused rather than expanded, which §7.5 states as its own
	// MUST NOT alongside the unsupported-identifier rule.
	for _, collation := range []string{"i;unicode-casemap", "i;made-up", "i;ascii-*", "*", " i;octet "} {
		t.Run(collation, func(t *testing.T) {
			req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body(collation)))
			req.Header.Set("Depth", "1")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			newServer().ServeHTTP(rr, req)

			assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-collation"))
		})
	}

	// The advertised collation is still served, so the refusal is scoped to what
	// CALDAV:supported-collation-set does not list.
	for _, collation := range []string{"i;ascii-casemap", "default"} {
		t.Run("supported/"+collation, func(t *testing.T) {
			req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body(collation)))
			req.Header.Set("Depth", "1")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			newServer().ServeHTTP(rr, req)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("calendar-query with collation %q = %d, want 207; body: %s", collation, rr.Code, rr.Body.String())
			}
		})
	}
}

// Section 7.5: Text Match with Different Collations
func TestRFC4791_TextMatchWithCollation(t *testing.T) {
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
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nSUMMARY:Cafe Meeting\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// RFC 4791 Section 7.5: Test with explicit collation
	body := `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT">
        <C:prop-filter name="SUMMARY">
          <C:text-match collation="i;ascii-casemap">cafe</C:text-match>
        </C:prop-filter>
      </C:comp-filter>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t, "/dav/calendars/1/event.ics")
}

// Section 7.5.1 and §9.4: CALDAV:supported-collation-set is defined wherever a
// text-matching report is supported -- for CalCard the calendar collection,
// which serves calendar-query -- and carries CALDAV:supported-collation text
// children each naming one collation identifier.
func TestRFC4791_SupportedCollationSetAdvertisedOnCalendarCollection(t *testing.T) {
	h, _, user := calendarPropertyServer(store.Calendar{})

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:supported-collation-set"))

	set := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropStatus(t, calQN("supported-collation-set"), http.StatusOK)

	var got []string
	for _, child := range set.Children {
		if child.Name != calQN("supported-collation") {
			t.Fatalf("supported-collation-set child = %s, want %s", qnString(child.Name), qnString(calQN("supported-collation")))
		}
		if len(child.Children) != 0 {
			t.Errorf("supported-collation carries child elements %s, want character data only", qnList(child.childNames()))
		}
		got = append(got, child.Value())
	}
	if len(got) == 0 {
		t.Fatal("supported-collation-set carries no CALDAV:supported-collation children")
	}
	// Every advertised collation must be one the text matcher actually applies,
	// so the property never promises matching semantics the server lacks.
	for _, collation := range got {
		if !slices.Contains(supportedCalendarCollations, collation) {
			t.Errorf("advertised collation %q is not one the matcher implements (%v)", collation, supportedCalendarCollations)
		}
	}
	if len(got) != len(supportedCalendarCollations) {
		t.Errorf("supported-collation-set = %v, want %v", got, supportedCalendarCollations)
	}
}

// Section 7.5.1: CALDAV:supported-collation-set is defined on every resource
// that supports a report doing text matching. §7 makes calendar-query available
// on calendar object resources, so a client that reaches one must be able to
// discover the collations it will match under -- on ordinary objects and on the
// virtual birthday collection alike.
func TestRFC4791_SupportedCollationSetAdvertisedOnCalendarObjectResources(t *testing.T) {
	assertAdvertised := func(t *testing.T, rr *httptest.ResponseRecorder, href string) {
		t.Helper()
		set := decodeMultistatus(t, rr).
			responseForHref(t, href).
			assertPropStatus(t, calQN("supported-collation-set"), http.StatusOK)

		var got []string
		for _, child := range set.Children {
			if child.Name != calQN("supported-collation") {
				t.Fatalf("supported-collation-set child = %s, want %s", qnString(child.Name), qnString(calQN("supported-collation")))
			}
			got = append(got, child.Value())
		}
		if !slices.Equal(got, supportedCalendarCollations) {
			t.Errorf("supported-collation-set on %s = %v, want %v", href, got, supportedCalendarCollations)
		}
	}

	t.Run("ordinary calendar object", func(t *testing.T) {
		h, _, user := calendarPropertyServer(store.Calendar{})
		h.store.Events = &fakeEventRepo{events: map[string]*store.Event{
			"1:standup": {CalendarID: 1, UID: "standup", ResourceName: "standup", ETag: "etag",
				RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:standup\r\nSUMMARY:Standup\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"},
		}}

		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, newCalendarPropfind(t, user, "/dav/calendars/1/standup.ics", "cal:supported-collation-set"))

		assertAdvertised(t, rr, "/dav/calendars/1/standup.ics")
	})

	// The birthday collection's objects are generated per request, so a client
	// reaches them by listing the collection rather than by naming one.
	t.Run("virtual birthday object", func(t *testing.T) {
		birthday := time.Date(1990, 5, 15, 0, 0, 0, 0, time.UTC)
		displayName := "Alice Example"
		h := &DavServer{store: &store.Store{
			Calendars: &fakeCalendarRepo{},
			Events:    &fakeEventRepo{},
			Contacts: &fakeContactRepo{contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", DisplayName: &displayName, Birthday: &birthday},
			}},
		}}
		user := &store.User{ID: 1}

		collection := fmt.Sprintf("/dav/calendars/%d/", birthdayCalendarID)
		req := newCalendarPropfind(t, user, collection, "cal:supported-collation-set")
		req.Header.Set("Depth", "1")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		assertAdvertised(t, rr, calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(5, "alice")))
	})
}

// Section 7.5.1: the property carries a SHOULD NOT for DAV:allprop, and that
// applies wherever it is defined -- including the calendar object resources it
// is served on.
func TestRFC4791_AllpropOmitsSupportedCollationSetOnCalendarObjects(t *testing.T) {
	h, _, user := calendarPropertyServer(store.Calendar{})
	h.store.Events = &fakeEventRepo{events: map[string]*store.Event{
		"1:standup": {CalendarID: 1, UID: "standup", ResourceName: "standup", ETag: "etag",
			RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:standup\r\nSUMMARY:Standup\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"},
	}}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/standup.ics", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/standup.ics").
		assertPropAbsent(t, calQN("supported-collation-set"))
}
