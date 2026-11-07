package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Section 5.3.1: MKCALENDAR creates a new calendar collection resource, which
// §2 makes a SHOULD-level requirement.
//
// The requirement is the postcondition, not the status. §5.3.1.1 gives
// "examples of response codes... by no means exhaustive", so nothing in
// RFC 4791 makes 201 mandatory; assertMKCalendarCreated pins the 201 CalCard
// returns as policy and asserts the §5.3.1 rule that a success body, when
// present, is a CALDAV:mkcalendar-response.
func TestRFC4791_MkcalendarCreatesCalendarCollection(t *testing.T) {
	calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/newcal", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Mkcalendar(rr, req)

	assertMKCalendarCreated(t, rr)

	if len(calRepo.calendars) != 1 {
		t.Fatalf("MKCALENDAR reported success but the store holds %d calendars, want 1", len(calRepo.calendars))
	}
	for _, created := range calRepo.calendars {
		if created.Name != "newcal" {
			t.Errorf("created calendar name = %q, want the last path segment %q", created.Name, "newcal")
		}
	}
}

func TestRFC4791_MKCALENDAR_ResourcetypeIsCollectionAndCalendar(t *testing.T) {
	calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/newcal", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Mkcalendar(rr, req)

	assertMKCalendarCreated(t, rr)

	propBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <d:resourcetype/>
  </d:prop>
</d:propfind>`
	req = httptest.NewRequest("PROPFIND", "/dav/calendars/newcal/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.Propfind(rr, req)

	// PROPFIND answers on the canonical by-ID href rather than echoing the
	// by-name Request-URI, which is legal: both URIs map to the one collection.
	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/calendars/1/")
	resp := ms.responseForHref(t, "/dav/calendars/1/")
	resp.assertPropChildNames(t, davQN("resourcetype"), davQN("collection"), calQN("calendar"))
}

// Section 5.3.1: properties carried by a MKCALENDAR body are applied to the new
// collection. TestRFC4791_MkcalendarFailedInstructionCreatesNothing covers the
// failure half.
func TestRFC4791_MKCALENDAR_BodySetsProperties(t *testing.T) {
	calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	user := &store.User{ID: 1}

	// §5.3.1.1 (CALDAV:valid-calendar-data): the timezone carried by a
	// MKCALENDAR body must be a valid iCalendar object wrapping exactly one
	// VTIMEZONE, so the fixture is VCALENDAR-wrapped rather than a bare
	// component. The STANDARD DTSTART is local time with no TZID and no "Z":
	// RFC 5545 §3.8.2.4 gives that as the only form admitted inside a
	// VTIMEZONE sub-component, so the UTC spelling would make the fixture
	// invalid and a strict server right to reject the request this test
	// requires to succeed.
	timezone := "BEGIN:VCALENDAR\nVERSION:2.0\nPRODID:-//CalCard//Strict Suite//EN\nBEGIN:VTIMEZONE\nTZID:UTC\nBEGIN:STANDARD\nDTSTART:19700101T000000\nTZOFFSETFROM:+0000\nTZOFFSETTO:+0000\nTZNAME:UTC\nEND:STANDARD\nEND:VTIMEZONE\nEND:VCALENDAR"
	body := `<?xml version="1.0" encoding="utf-8"?>
<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:set>
    <d:prop>
      <d:displayname>Strict Suite Calendar</d:displayname>
      <cal:calendar-description>Strict suite test</cal:calendar-description>
      <cal:calendar-timezone>` + timezone + `</cal:calendar-timezone>
    </d:prop>
  </d:set>
</cal:mkcalendar>`

	req := httptest.NewRequest("MKCALENDAR", "/dav/calendars/propscal", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Mkcalendar(rr, req)

	assertMKCalendarCreated(t, rr)

	propBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <d:displayname/>
    <cal:calendar-description/>
    <cal:calendar-timezone/>
  </d:prop>
</d:propfind>`
	req = httptest.NewRequest("PROPFIND", "/dav/calendars/propscal/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.Propfind(rr, req)

	ms := decodeMultistatus(t, rr)
	resp := ms.responseForHref(t, "/dav/calendars/1/")
	resp.assertPropValue(t, davQN("displayname"), http.StatusOK, "Strict Suite Calendar")
	resp.assertPropValue(t, calQN("calendar-description"), http.StatusOK, "Strict suite test")
	resp.assertPropValue(t, calQN("calendar-timezone"), http.StatusOK, timezone)
}

// Section 5.3.1.1 (CALDAV:calendar-collection-location-ok) and §1.3: a
// Request-URI where no calendar collection can be created fails that
// precondition, reported as a child of a top-level DAV:error. §1.3 fixes the
// status at 403 when the request can never succeed and 409 when the user can
// resolve the conflict, which is what separates the cases below.
func TestRFC4791_MkcalendarInvalidPath(t *testing.T) {
	tests := []struct {
		name       string
		path       string
		wantStatus int
	}{
		{
			// The Request-URI is the calendar home collection itself.
			name:       "no collection name",
			path:       "/dav/calendars/",
			wantStatus: http.StatusForbidden,
		},
		{
			// Outside the one namespace that holds calendar collections.
			name:       "outside the calendar home",
			path:       "/dav/addressbooks/work",
			wantStatus: http.StatusForbidden,
		},
		{
			// A numeric last segment belongs to the by-ID namespace.
			name:       "numeric collection name",
			path:       "/dav/calendars/123",
			wantStatus: http.StatusForbidden,
		},
		{
			// The parent collection does not exist, and creating it first would
			// let the request succeed.
			name:       "missing parent collection",
			path:       "/dav/calendars/missing/work",
			wantStatus: http.StatusConflict,
		},
		{
			// Numeric path parsing alone does not prove the parent exists.
			name:       "missing numeric parent collection",
			path:       "/dav/calendars/999/work",
			wantStatus: http.StatusConflict,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
			h := &DavServer{store: &store.Store{Calendars: calRepo}}
			user := &store.User{ID: 1}

			req := httptest.NewRequest("MKCALENDAR", tc.path, nil)
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Mkcalendar(rr, req)

			assertErrorConditions(t, rr, tc.wantStatus, calQN("calendar-collection-location-ok"))
			if len(calRepo.calendars) != 0 {
				t.Errorf("MKCALENDAR at %s created %d calendars, want none", tc.path, len(calRepo.calendars))
			}
		})
	}
}

// mkcalendarBody wraps property elements in the CALDAV:mkcalendar grammar
// RFC 4791 §9.2 defines.
func mkcalendarBody(properties ...string) string {
	return `<?xml version="1.0" encoding="utf-8"?>
<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:ical="http://apple.com/ns/ical/">
  <d:set><d:prop>` + strings.Join(properties, "") + `</d:prop></d:set>
</cal:mkcalendar>`
}

// wrappedVTimezone is a CALDAV:calendar-timezone value in the form RFC 4791
// §5.2.2 requires: an iCalendar object holding exactly one VTIMEZONE. The
// STANDARD DTSTART is local time with no TZID and no "Z", which RFC 5545
// §3.8.2.4 gives as the only form admitted inside a VTIMEZONE sub-component.
const wrappedVTimezone = "BEGIN:VCALENDAR\nVERSION:2.0\nPRODID:" + testProdID +
	"\nBEGIN:VTIMEZONE\nTZID:America/Chicago\nBEGIN:STANDARD\nDTSTART:19701101T020000\nTZOFFSETFROM:-0500\nTZOFFSETTO:-0600\nEND:STANDARD\nEND:VTIMEZONE\nEND:VCALENDAR"

func newMkcalendarRequest(t *testing.T, user *store.User, path, body string) *http.Request {
	t.Helper()
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest("MKCALENDAR", path, nil)
	} else {
		req = httptest.NewRequest("MKCALENDAR", path, strings.NewReader(body))
	}
	return req.WithContext(auth.WithUser(req.Context(), user))
}

// Section 5.3.1: a MKCALENDAR response body is a CALDAV:mkcalendar-response
// element, and a successful response carries Cache-Control: no-cache.
func TestRFC4791_MkcalendarResponseElementAndCacheControl(t *testing.T) {
	calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	user := &store.User{ID: 1}

	body := mkcalendarBody(`<d:displayname>Work</d:displayname>`,
		`<cal:calendar-description>Team calendar</cal:calendar-description>`)
	rr := httptest.NewRecorder()
	h.Mkcalendar(rr, newMkcalendarRequest(t, user, "/dav/calendars/work", body))

	assertMKCalendarCreated(t, rr)
	if got := rr.Header().Get("Cache-Control"); got != "no-cache" {
		t.Errorf("Cache-Control = %q, want %q", got, "no-cache")
	}

	// §9.3 declares the element ANY; CalCard reports the properties it applied,
	// so the body is a mkcalendar-response carrying one 200 propstat over them.
	root, err := parseRootElement(rr.Body.Bytes(), calQN("mkcalendar-response"))
	if err != nil {
		t.Fatalf("decode CALDAV:mkcalendar-response: %v; body: %s", err, rr.Body.String())
	}
	propstat, err := parsePropstat(assertSoleChild(t, root, davQN("propstat")))
	if err != nil {
		t.Fatalf("decode DAV:propstat: %v", err)
	}
	if got := statusCodeFromLine(t, propstat.Status); got != http.StatusOK {
		t.Errorf("mkcalendar-response propstat status = %d, want 200", got)
	}
	want := []xml.Name{davQN("displayname"), calQN("calendar-description")}
	if got := qnList(propBagNames(propstat.Prop)); got != qnList(want) {
		t.Errorf("mkcalendar-response reports %s, want %s", got, qnList(want))
	}
}

// Section 5.3.1: a MKCALENDAR request body, when present, is a
// CALDAV:mkcalendar element and nothing else.
func TestRFC4791_MkcalendarRejectsForeignRequestBody(t *testing.T) {
	bodies := map[string]string{
		"DAV:mkcalendar":     `<d:mkcalendar xmlns:d="DAV:"><d:set><d:prop><d:displayname>Work</d:displayname></d:prop></d:set></d:mkcalendar>`,
		"DAV:mkcol":          `<d:mkcol xmlns:d="DAV:"><d:set><d:prop><d:displayname>Work</d:displayname></d:prop></d:set></d:mkcol>`,
		"DAV:propertyupdate": `<d:propertyupdate xmlns:d="DAV:"><d:set><d:prop><d:displayname>Work</d:displayname></d:prop></d:set></d:propertyupdate>`,
		"CALDAV:set only":    `<cal:set xmlns:cal="urn:ietf:params:xml:ns:caldav"/>`,
		"DAV:remove inside mkcalendar": `<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">` +
			`<d:remove><d:prop><d:displayname/></d:prop></d:remove></cal:mkcalendar>`,
	}

	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
			h := &DavServer{store: &store.Store{Calendars: calRepo}}
			rr := httptest.NewRecorder()

			h.Mkcalendar(rr, newMkcalendarRequest(t, &store.User{ID: 1}, "/dav/calendars/work", body))

			if rr.Code != http.StatusBadRequest {
				t.Errorf("MKCALENDAR with a %s body = %d, want 400; body: %s", name, rr.Code, rr.Body.String())
			}
			if len(calRepo.calendars) != 0 {
				t.Errorf("MKCALENDAR with a %s body created %d calendars, want none", name, len(calRepo.calendars))
			}
		})
	}
}

// Section 5.3.1: property instructions are processed in document order, so the
// last of two naming one property wins. Both live in the one
// DAV:set the §9.2 content model admits.
func TestRFC4791_MkcalendarProcessesInstructionsInDocumentOrder(t *testing.T) {
	calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	user := &store.User{ID: 1}

	body := mkcalendarBody(
		`<d:displayname>First</d:displayname>`,
		`<d:displayname>Second</d:displayname>`)
	rr := httptest.NewRecorder()
	h.Mkcalendar(rr, newMkcalendarRequest(t, user, "/dav/calendars/ordered", body))

	assertMKCalendarCreated(t, rr)
	if len(calRepo.calendars) != 1 {
		t.Fatalf("MKCALENDAR created %d calendars, want 1", len(calRepo.calendars))
	}
	for _, created := range calRepo.calendars {
		if created.Name != "Second" {
			t.Errorf("displayname = %q, want %q: the later instruction in document order wins", created.Name, "Second")
		}
	}
}

// Section 9.2 fixes the content model as <!ELEMENT mkcalendar (DAV:set)>: one
// DAV:set, no character data beside it, and one document. A body outside that
// grammar is refused rather than partly applied.
func TestRFC4791_MkcalendarEnforcesRequestGrammar(t *testing.T) {
	bodies := map[string]string{
		"two DAV:set elements": `<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">` +
			`<d:set><d:prop><d:displayname>First</d:displayname></d:prop></d:set>` +
			`<d:set><d:prop><d:displayname>Second</d:displayname></d:prop></d:set>` +
			`</cal:mkcalendar>`,
		"no DAV:set at all": `<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav"></cal:mkcalendar>`,
		"character data beside the set": `<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">stray text` +
			`<d:set><d:prop><d:displayname>Work</d:displayname></d:prop></d:set></cal:mkcalendar>`,
		"a second document after the root": `<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">` +
			`<d:set><d:prop><d:displayname>Work</d:displayname></d:prop></d:set></cal:mkcalendar>` +
			`<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">` +
			`<d:set><d:prop><d:displayname>Smuggled</d:displayname></d:prop></d:set></cal:mkcalendar>`,
		"trailing character data after the root": `<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">` +
			`<d:set><d:prop><d:displayname>Work</d:displayname></d:prop></d:set></cal:mkcalendar>trailing`,
		"trailing directive after the root": `<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">` +
			`<d:set><d:prop><d:displayname>Work</d:displayname></d:prop></d:set></cal:mkcalendar><!trailing>`,
	}

	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
			h := &DavServer{store: &store.Store{Calendars: calRepo}}
			rr := httptest.NewRecorder()

			h.Mkcalendar(rr, newMkcalendarRequest(t, &store.User{ID: 1}, "/dav/calendars/work", body))

			if rr.Code != http.StatusBadRequest {
				t.Errorf("MKCALENDAR with %s = %d, want 400; body: %s", name, rr.Code, rr.Body.String())
			}
			if len(calRepo.calendars) != 0 {
				t.Errorf("MKCALENDAR with %s created %d calendars, want none", name, len(calRepo.calendars))
			}
		})
	}

	// §5.3.1 leaves the body optional, so a request that sends none still
	// creates the collection: the grammar constrains a body that is present.
	t.Run("no body at all", func(t *testing.T) {
		calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
		h := &DavServer{store: &store.Store{Calendars: calRepo}}
		rr := httptest.NewRecorder()

		h.Mkcalendar(rr, newMkcalendarRequest(t, &store.User{ID: 1}, "/dav/calendars/work", ""))

		assertMKCalendarCreated(t, rr)
	})
}

// Section 5.3.1: when a property instruction fails, all of them fail. The
// response is the RFC 2518 §12.13.2 result -- a 207 carrying the failing
// property's own status and 424 for the rest -- and no collection is created.
func TestRFC4791_MkcalendarFailedInstructionCreatesNothing(t *testing.T) {
	calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	user := &store.User{ID: 1}

	// DAV:getetag is a protected live property, so setting it can never succeed.
	body := mkcalendarBody(
		`<d:displayname>Work</d:displayname>`,
		`<d:getetag>"forged"</d:getetag>`,
		`<cal:calendar-description>Team calendar</cal:calendar-description>`)
	rr := httptest.NewRecorder()
	h.Mkcalendar(rr, newMkcalendarRequest(t, user, "/dav/calendars/work", body))

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("MKCALENDAR with a failing instruction = %d, want 207; body: %s", rr.Code, rr.Body.String())
	}
	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/work")
	resp.assertPropstatNames(t, http.StatusForbidden, davQN("getetag"))
	resp.assertPropstatNames(t, http.StatusFailedDependency, davQN("displayname"), calQN("calendar-description"))

	if len(calRepo.calendars) != 0 {
		t.Errorf("failed MKCALENDAR created %d calendars, want none", len(calRepo.calendars))
	}

	// The prior server state is restored exactly, so the same request succeeds
	// once the offending instruction is dropped.
	rr = httptest.NewRecorder()
	h.Mkcalendar(rr, newMkcalendarRequest(t, user, "/dav/calendars/work",
		mkcalendarBody(`<d:displayname>Work</d:displayname>`)))
	assertMKCalendarCreated(t, rr)
}

// Section 5.3.1: MKCALENDAR is all-or-none, so a failure at any point after the
// collection row is written must leave no trace of it -- not the collection,
// and not the dead properties already persisted against its path. Dead
// properties are keyed by path alone, so a rollback that only removed the
// collection would strand them where the next collection to take that path
// would inherit them.
func TestRFC4791_MkcalendarFailureAfterCreateLeavesNoState(t *testing.T) {
	const statePath = "/dav/calendars/1"
	body := mkcalendarBody(`<d:displayname>Work</d:displayname>`,
		`<x:note xmlns:x="urn:example:custom">keep</x:note>`)

	tests := map[string]struct {
		store func(*fakeCalendarRepo, *fakeDeadPropertyRepo, *fakeLockRepo)
	}{
		"dead property write fails": {
			store: func(_ *fakeCalendarRepo, dead *fakeDeadPropertyRepo, _ *fakeLockRepo) {
				dead.applyErr = errors.New("dead property write failed")
			},
		},
		"lock rebind fails after dead properties are written": {
			store: func(_ *fakeCalendarRepo, _ *fakeDeadPropertyRepo, locks *fakeLockRepo) {
				locks.moveResourcePathErr = errors.New("lock rebind failed")
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
			dead := &fakeDeadPropertyRepo{}
			// A lock on the unresolved Request-URI is what MKCALENDAR rebinds onto
			// the created collection, so the rebind has something to move.
			locks := &fakeLockRepo{locks: map[string]*store.Lock{
				"pending": {Token: "pending", ResourcePath: "/dav/calendars/work", ExpiresAt: time.Now().Add(time.Hour)},
			}}
			tc.store(calRepo, dead, locks)
			h := &DavServer{store: &store.Store{
				Calendars:      calRepo,
				CalendarState:  &fakeCalendarStateCreator{calendars: calRepo, dead: dead, locks: locks},
				DeadProperties: dead,
				Locks:          locks,
			}}

			rr := httptest.NewRecorder()
			h.Mkcalendar(rr, newMkcalendarRequest(t, &store.User{ID: 1}, "/dav/calendars/work", body))

			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("MKCALENDAR = %d, want 500; body: %s", rr.Code, rr.Body.String())
			}
			if len(calRepo.calendars) != 0 {
				t.Errorf("failed MKCALENDAR left %d calendars, want none", len(calRepo.calendars))
			}
			if len(dead.properties[statePath]) != 0 {
				t.Errorf("failed MKCALENDAR left dead properties at %s: %#v", statePath, dead.properties[statePath])
			}
			if got := locks.locks["pending"]; got == nil || got.ResourcePath != "/dav/calendars/work" {
				t.Errorf("failed MKCALENDAR moved the pending lock: %#v", locks.locks)
			}
		})
	}
}

// Section 5.3.1: a backend without a transaction or another atomic creation
// primitive is refused before the collection write. A failing Delete proves
// this path does not rely on best-effort compensation to simulate atomicity.
func TestRFC4791_MkcalendarRefusesNonAtomicStateCreationBeforeWrite(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		calendars: make(map[int64]*store.Calendar),
		deleteErr: errors.New("rollback delete failed"),
	}
	dead := &fakeDeadPropertyRepo{applyErr: errors.New("dead property write failed")}
	h := &DavServer{store: &store.Store{Calendars: calRepo, DeadProperties: dead}}

	rr := httptest.NewRecorder()
	h.Mkcalendar(rr, newMkcalendarRequest(t, &store.User{ID: 1}, "/dav/calendars/work",
		mkcalendarBody(`<x:note xmlns:x="urn:example:custom">keep</x:note>`)))

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("MKCALENDAR = %d, want 500; body: %s", rr.Code, rr.Body.String())
	}
	if len(calRepo.calendars) != 0 {
		t.Fatalf("failed MKCALENDAR left %d calendars, want none", len(calRepo.calendars))
	}
}

// Section 5.3.1.1 (CALDAV:calendar-collection-location-ok) and §1.3: a 409 says
// the client can resolve the location and resubmit. A repository that cannot
// answer says nothing about the location, so it is reported as the server-side
// failure it is.
func TestRFC4791_MkcalendarLocationCheckDoesNotMaskRepositoryFailures(t *testing.T) {
	calRepo := &failingCalendarListRepo{err: errors.New("database unavailable")}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}

	rr := httptest.NewRecorder()
	h.Mkcalendar(rr, newMkcalendarRequest(t, &store.User{ID: 1}, "/dav/calendars/parent/child", ""))

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("MKCALENDAR under an unreadable parent = %d, want 500; body: %s", rr.Code, rr.Body.String())
	}
}

// failingCalendarListRepo fails every lookup that reaches the database, which is
// how an outage reaches a handler that resolves a collection by name.
type failingCalendarListRepo struct {
	fakeCalendarRepo
	err error
}

func (f *failingCalendarListRepo) ListAccessible(context.Context, int64) ([]store.CalendarAccess, error) {
	return nil, f.err
}

func (f *failingCalendarListRepo) ListByUser(context.Context, int64) ([]store.Calendar, error) {
	return nil, f.err
}

// Section 5.3.1.1 (DAV:resource-must-be-null) and §1.3: no resource may exist at
// the Request-URI, and the failure names the condition under a top-level
// DAV:error. The user can remove the existing collection and resubmit, so §1.3
// makes it a 409.
func TestRFC4791_MkcalendarOnExistingResourceReportsResourceMustBeNull(t *testing.T) {
	calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
	h := &DavServer{store: &store.Store{Calendars: calRepo}}
	user := &store.User{ID: 1}

	rr := httptest.NewRecorder()
	h.Mkcalendar(rr, newMkcalendarRequest(t, user, "/dav/calendars/testcal", ""))
	assertMKCalendarCreated(t, rr)

	rr = httptest.NewRecorder()
	h.Mkcalendar(rr, newMkcalendarRequest(t, user, "/dav/calendars/testcal", ""))

	assertErrorConditions(t, rr, http.StatusConflict, davQN("resource-must-be-null"))
	if len(calRepo.calendars) != 1 {
		t.Errorf("the refused MKCALENDAR left %d calendars, want the 1 that already existed", len(calRepo.calendars))
	}
}

// Section 5.3.1.1 (CALDAV:valid-calendar-data): a CALDAV:calendar-timezone in a
// MKCALENDAR body is a valid iCalendar object containing exactly one VTIMEZONE.
// The valid case also proves the value round-trips.
func TestRFC4791_MkcalendarValidatesCalendarTimezone(t *testing.T) {
	invalid := map[string]string{
		"bare component": "BEGIN:VTIMEZONE\nTZID:America/Chicago\nEND:VTIMEZONE",
		"two components": "BEGIN:VCALENDAR\nVERSION:2.0\nBEGIN:VTIMEZONE\nTZID:A\nEND:VTIMEZONE\nBEGIN:VTIMEZONE\nTZID:B\nEND:VTIMEZONE\nEND:VCALENDAR",
		"no VTIMEZONE":   "BEGIN:VCALENDAR\nVERSION:2.0\nEND:VCALENDAR",
		"not iCalendar":  "this is not a calendar",
		"missing TZID":   "BEGIN:VCALENDAR\nVERSION:2.0\nBEGIN:VTIMEZONE\nEND:VTIMEZONE\nEND:VCALENDAR",
	}
	for name, value := range invalid {
		t.Run(name, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
			h := &DavServer{store: &store.Store{Calendars: calRepo}}
			body := mkcalendarBody(`<cal:calendar-timezone>` + value + `</cal:calendar-timezone>`)
			rr := httptest.NewRecorder()

			h.Mkcalendar(rr, newMkcalendarRequest(t, &store.User{ID: 1}, "/dav/calendars/work", body))

			assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-data"))
			if len(calRepo.calendars) != 0 {
				t.Errorf("MKCALENDAR with an invalid timezone created %d calendars, want none", len(calRepo.calendars))
			}
		})
	}

	t.Run("valid object round-trips", func(t *testing.T) {
		calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
		h := &DavServer{store: &store.Store{Calendars: calRepo}}
		user := &store.User{ID: 1}
		body := mkcalendarBody(`<cal:calendar-timezone>` + wrappedVTimezone + `</cal:calendar-timezone>`)
		rr := httptest.NewRecorder()

		h.Mkcalendar(rr, newMkcalendarRequest(t, user, "/dav/calendars/work", body))
		assertMKCalendarCreated(t, rr)

		rr = httptest.NewRecorder()
		h.Propfind(rr, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:calendar-timezone"))
		decodeMultistatus(t, rr).
			responseForHref(t, "/dav/calendars/1/").
			assertPropValue(t, calQN("calendar-timezone"), http.StatusOK, wrappedVTimezone)
	})
}

// Section 5.2.3: a MKCALENDAR body may set the initial
// CALDAV:supported-calendar-component-set, which the created collection then
// advertises and enforces. §5.2.3's content model is one or more empty
// CALDAV:comp elements carrying a name attribute, so a body breaking it fails.
func TestRFC4791_MkcalendarSetsSupportedCalendarComponentSet(t *testing.T) {
	t.Run("restricts the created collection", func(t *testing.T) {
		calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
		user := &store.User{ID: 1}

		body := mkcalendarBody(`<cal:supported-calendar-component-set><cal:comp name="VTODO"/></cal:supported-calendar-component-set>`)
		rr := httptest.NewRecorder()
		h.Mkcalendar(rr, newMkcalendarRequest(t, user, "/dav/calendars/tasks", body))
		assertMKCalendarCreated(t, rr)

		rr = httptest.NewRecorder()
		h.Propfind(rr, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:supported-calendar-component-set"))
		decodeMultistatus(t, rr).
			responseForHref(t, "/dav/calendars/1/").
			assertSupportedComponents(t, "VTODO")

		req := newCalendarPutRequest("/dav/calendars/1/meeting.ics", strings.NewReader(buildCalendarObject(buildVEvent("rejected-event"))))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()
		h.Put(rr, req)
		assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-component"))
	})

	malformed := map[string]string{
		"no comp children":    `<cal:supported-calendar-component-set/>`,
		"comp without a name": `<cal:supported-calendar-component-set><cal:comp/></cal:supported-calendar-component-set>`,
		"foreign child":       `<cal:supported-calendar-component-set><d:comp name="VEVENT"/></cal:supported-calendar-component-set>`,
		"unsupported type":    `<cal:supported-calendar-component-set><cal:comp name="VTIMEZONE"/></cal:supported-calendar-component-set>`,
		"comp with a child":   `<cal:supported-calendar-component-set><cal:comp name="VEVENT"><cal:comp name="VALARM"/></cal:comp></cal:supported-calendar-component-set>`,
		"text beside comp":    `<cal:supported-calendar-component-set>junk<cal:comp name="VEVENT"/></cal:supported-calendar-component-set>`,
	}
	for name, element := range malformed {
		t.Run(name, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
			h := &DavServer{store: &store.Store{Calendars: calRepo}}
			rr := httptest.NewRecorder()

			h.Mkcalendar(rr, newMkcalendarRequest(t, &store.User{ID: 1}, "/dav/calendars/tasks",
				mkcalendarBody(element, `<d:displayname>Tasks</d:displayname>`)))

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("MKCALENDAR with a malformed component set = %d, want 207; body: %s", rr.Code, rr.Body.String())
			}
			resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/tasks")
			resp.assertPropstatNames(t, http.StatusConflict, calQN("supported-calendar-component-set"))
			resp.assertPropstatNames(t, http.StatusFailedDependency, davQN("displayname"))
			if len(calRepo.calendars) != 0 {
				t.Errorf("MKCALENDAR with a malformed component set created %d calendars, want none", len(calRepo.calendars))
			}
		})
	}
}

// Section 5.3.1: a MKCALENDAR body may carry properties the server does not
// recognize, which become dead properties on the created collection rather than
// failing the request (RFC 4918 §15).
func TestRFC4791_MkcalendarStoresUnrecognizedPropertiesAsDeadProperties(t *testing.T) {
	calRepo := &fakeCalendarRepo{calendars: make(map[int64]*store.Calendar)}
	deadRepo := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{}}
	h := &DavServer{store: &store.Store{
		Calendars:      calRepo,
		CalendarState:  &fakeCalendarStateCreator{calendars: calRepo, dead: deadRepo},
		Events:         &fakeEventRepo{},
		DeadProperties: deadRepo,
	}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<cal:mkcalendar xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:x="urn:example:vendor">
  <d:set><d:prop><x:note>keep me</x:note></d:prop></d:set>
</cal:mkcalendar>`
	rr := httptest.NewRecorder()
	h.Mkcalendar(rr, newMkcalendarRequest(t, user, "/dav/calendars/work", body))
	assertMKCalendarCreated(t, rr)

	rr = httptest.NewRecorder()
	propfind := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:x="urn:example:vendor"><d:prop><x:note/></d:prop></d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(propfind))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	h.Propfind(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropValue(t, qn("urn:example:vendor", "note"), http.StatusOK, "keep me")
}
