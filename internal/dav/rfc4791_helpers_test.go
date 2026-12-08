package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// Shared calendar object fixtures.
//
// RFC 4791 §5.3.2.1 requires data submitted by PUT to be valid for its media
// type, so a PUT this suite expects to succeed cannot send an object RFC 5545
// rejects: the strict validator answers such a fixture before it reaches the
// behavior the test names, and the test stops measuring what it says it
// measures. A
// precondition test stays valid in every respect but the one condition it
// exercises, which is what makes that condition the reason for the failure.
const (
	// testProdID is the PRODID that RFC 5545 §3.6 requires of every iCalendar
	// object, alongside VERSION.
	testProdID = "-//CalCard//Strict Suite//EN"
	// testDTStamp and testDTStart are the DATE-TIME values a fixture carries
	// when the test does not care what they are. Both sit inside the
	// min-date-time and max-date-time window ical.MinDateTime and
	// ical.MaxDateTime define.
	testDTStamp = "20240601T000000Z"
	testDTStart = "20240601T100000Z"
)

// buildCalendarObject wraps body — the components of the object, preceded by
// any object-level property lines the caller adds — in the VCALENDAR frame of
// RFC 5545 §3.6: VERSION and PRODID exactly once each, around at least one
// component.
func buildCalendarObject(body ...string) string {
	return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:" + testProdID + "\r\n" +
		strings.Join(body, "") + "END:VCALENDAR\r\n"
}

// buildComponent builds one calendar component from its property lines, for the
// cases that need a component missing a property RFC 5545 makes required.
func buildComponent(name string, lines ...string) string {
	var b strings.Builder
	b.WriteString("BEGIN:" + name + "\r\n")
	for _, line := range lines {
		b.WriteString(line)
		// A nested component already ends its last line.
		if !strings.HasSuffix(line, "\r\n") {
			b.WriteString("\r\n")
		}
	}
	b.WriteString("END:" + name + "\r\n")
	return b.String()
}

// buildVEvent returns a VEVENT carrying the properties RFC 5545 §3.6.1 makes
// required — UID and DTSTAMP always, and DTSTART for an object specifying no
// METHOD — followed by the caller's own lines.
func buildVEvent(uid string, lines ...string) string {
	return buildComponent("VEVENT", withRequiredProperties(lines,
		"UID:"+uid, "DTSTAMP:"+testDTStamp, "DTSTART:"+testDTStart)...)
}

// buildVTodo returns a VTODO carrying the UID and DTSTAMP that RFC 5545 §3.6.2
// makes required. A VTODO requires no DTSTART.
func buildVTodo(uid string, lines ...string) string {
	return buildComponent("VTODO", withRequiredProperties(lines,
		"UID:"+uid, "DTSTAMP:"+testDTStamp)...)
}

// buildVJournal returns a VJOURNAL carrying the UID and DTSTAMP that RFC 5545
// §3.6.3 makes required.
func buildVJournal(uid string, lines ...string) string {
	return buildComponent("VJOURNAL", withRequiredProperties(lines,
		"UID:"+uid, "DTSTAMP:"+testDTStamp)...)
}

// buildVFreeBusy returns a VFREEBUSY carrying the UID, DTSTAMP, DTSTART and
// DTEND that RFC 5545 §3.6.4 admits; UID and DTSTAMP are the required pair.
func buildVFreeBusy(uid string, lines ...string) string {
	return buildComponent("VFREEBUSY", withRequiredProperties(lines,
		"UID:"+uid, "DTSTAMP:"+testDTStamp, "DTSTART:"+testDTStart, "DTEND:20240601T120000Z")...)
}

// withRequiredProperties prefixes lines with each required property the caller
// did not supply itself. A caller that controls one of them — a date-limit test
// choosing its own DTSTART — replaces the default rather than joining it, since
// RFC 5545 admits only one DTSTAMP, UID or DTSTART per component.
func withRequiredProperties(lines []string, required ...string) []string {
	out := make([]string, 0, len(required)+len(lines))
	for _, property := range required {
		name, _, _ := strings.Cut(property, ":")
		if !carriesProperty(lines, name) {
			out = append(out, property)
		}
	}
	return append(out, lines...)
}

// carriesProperty reports whether lines already spell the named property, in
// either the bare "NAME:" form or the parameterized "NAME;" one.
func carriesProperty(lines []string, name string) bool {
	for _, line := range lines {
		if strings.HasPrefix(line, name+":") || strings.HasPrefix(line, name+";") {
			return true
		}
	}
	return false
}

// --- Discovery, calendar collection properties, and MKCALENDAR ------------

// newCalendarPropfind builds a PROPFIND request naming exactly the properties
// given as prefixed wire names, so the CalDAV properties RFC 4791 keeps out of
// DAV:allprop can still be observed.
func newCalendarPropfind(t *testing.T, user *store.User, href string, properties ...string) *http.Request {
	t.Helper()
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?>` + "\n")
	b.WriteString(`<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:card="urn:ietf:params:xml:ns:carddav"><d:prop>`)
	for _, property := range properties {
		b.WriteString("<" + property + "/>")
	}
	b.WriteString(`</d:prop></d:propfind>`)
	req := httptest.NewRequest("PROPFIND", href, strings.NewReader(b.String()))
	req.Header.Set("Depth", "0")
	return req.WithContext(auth.WithUser(req.Context(), user))
}

// calendarPropertyServer returns a server holding one writable calendar at
// /dav/calendars/1/ built from cal, with cal's identity fields filled in.
func calendarPropertyServer(cal store.Calendar) (*DavServer, *fakeCalendarRepo, *store.User) {
	if cal.ID == 0 {
		cal.ID = 1
	}
	cal.UserID = 1
	if cal.Name == "" {
		cal.Name = "Test"
	}
	if cal.UpdatedAt.IsZero() {
		cal.UpdatedAt = store.Now()
	}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{{Calendar: cal, Editor: true}},
		calendars:  map[int64]*store.Calendar{cal.ID: &cal},
	}
	return &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}, calRepo, &store.User{ID: 1}
}

// assertUIDConflict asserts the CALDAV:no-uid-conflict precondition of RFC 4791
// §5.3.2.1 together with the DAV:href its definition gives it: the URL of the
// resource already using the submitted UID.
func assertUIDConflict(t *testing.T, rr *httptest.ResponseRecorder, wantHref string) {
	t.Helper()
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409; body: %s", rr.Code, rr.Body.String())
	}
	root, err := parseRootElement(rr.Body.Bytes(), davQN("error"))
	if err != nil {
		t.Fatalf("decode DAV:error: %v; body: %s", err, rr.Body.String())
	}
	if len(root.Children) != 1 || root.Children[0].Name != calQN("no-uid-conflict") {
		t.Fatalf("DAV:error children = %s, want one CALDAV:no-uid-conflict", qnList(childNames(root)))
	}
	conflict := root.Children[0]
	if len(conflict.Children) != 1 || conflict.Children[0].Name != davQN("href") {
		t.Fatalf("CALDAV:no-uid-conflict children = %s, want one DAV:href", qnList(childNames(conflict)))
	}
	if got := strings.TrimSpace(conflict.Children[0].Text); got != wantHref {
		t.Errorf("conflicting resource href = %q, want %q", got, wantHref)
	}
}

// assertMKCalendarCreated asserts the normative half of RFC 4791 §5.3.1 — a
// success body, when present, is a CALDAV:mkcalendar-response element — and
// pins the exact success status CalCard returns.
//
// The status half is CalCard policy, not an RFC 4791 requirement. §5.3.1.1 is
// "examples of response codes... by no means exhaustive", so it cannot make 201
// mandatory; a server answering 200 with a mkcalendar-response body would be
// conformant. CalCard answers 201, and pinning that here is what keeps the
// callers' postcondition assertions anchored to a known response.
func assertMKCalendarCreated(t *testing.T, rr *httptest.ResponseRecorder) {
	t.Helper()
	if rr.Code != http.StatusCreated {
		t.Fatalf("MKCALENDAR status = %d, want the 201 Created CalCard returns on success; body: %s", rr.Code, rr.Body.String())
	}
	if strings.TrimSpace(rr.Body.String()) == "" {
		return
	}
	// §9.3 declares the element ANY, so only its identity is asserted here.
	if _, err := parseRootElement(rr.Body.Bytes(), calQN("mkcalendar-response")); err != nil {
		t.Fatalf("RFC 4791 §5.3.1: a MKCALENDAR success body must be CALDAV:mkcalendar-response: %v; body: %s", err, rr.Body.String())
	}
}
