package dav

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// allocatedDuring is how many octets run allocates.
func allocatedDuring(run func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	run()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

const expandYearsQueryBody = `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data><C:expand start="20240101T000000Z" end="20270101T000000Z"/></C:calendar-data></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"/></C:filter>
</C:calendar-query>`

// An expanded recurrence set (RFC 4791 §9.6.5) can be a thousand times the
// stored object. A query whose first match already expands past the byte
// ceiling stops that expansion once its output passes what the budget has
// left, and projects no other match: here each of 160 small events expands to
// about 250 KB, so projecting the batch its objects were read in before
// charging any of it would build some 40 MB to answer a 64 KB ceiling.
func TestCalendarQueryStopsProjectingAtTheFirstResponsePastTheBudget(t *testing.T) {
	h, _ := largeEventServer(t, byteBudgetConfig(64*1024), 160, 100, "RRULE:FREQ=DAILY;COUNT=1000")

	var rr *httptest.ResponseRecorder
	allocated := allocatedDuring(func() { rr = limitsReportRequest(t, h, expandYearsQueryBody) })

	assertBareInsufficientStorage(t, rr)
	if allocated > 16<<20 {
		t.Fatalf("the query allocated %d MB answering a 64 KB ceiling: it projected matches past the first response that did not fit", allocated>>20)
	}
}

// A single expansion is bounded by the budget left, not by the instance cap:
// one event whose expansion alone passes the ceiling stops being built there.
func TestCalendarDataProjectionStopsAtItsOutputLimit(t *testing.T) {
	raw := buildCalendarObject(buildVEvent("long", "DTSTART:20240101T090000Z", "DTEND:20240101T100000Z", "DESCRIPTION:"+strings.Repeat("x", 2000), "RRULE:FREQ=DAILY;COUNT=1000"))
	projection := newCalendarDataProjection(&calendarDataEl{Expand: &calendarRange{Start: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), End: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}}, floatingZone{})

	whole, err := filterICalendarData(raw, projection)
	if err != nil || len(whole) < 2_000_000 {
		t.Fatalf("unbounded expansion = %d octets, %v; want the whole 2 MB set", len(whole), err)
	}
	var bounded string
	allocated := allocatedDuring(func() { bounded, err = filterICalendarData(raw, projection.withOutputLimit(64*1024)) })
	if !errors.Is(err, errMultistatusTooLarge) || bounded != "" {
		t.Fatalf("bounded expansion = %d octets, %v; want errMultistatusTooLarge", len(bounded), err)
	}
	if allocated > 1<<20 {
		t.Fatalf("the bounded expansion allocated %d KB for a 64 KB limit", allocated>>10)
	}
	if exact, err := filterICalendarData(raw, projection.withOutputLimit(len(whole))); err != nil || exact != whole {
		t.Fatalf("an expansion exactly at its limit = %d octets, %v; want it whole", len(exact), err)
	}
}

// The filter decides which resources match before any of them is projected,
// on work of its own: expanding an early match must not spend the work a
// later resource needs to be judged, or that resource would be kept unjudged
// and answered although the filter excludes it.
func TestCalendarQueryProjectionNeverChangesWhichEventsMatch(t *testing.T) {
	skipUnderRace(t, "follows a costly zone on one goroutine")
	expensive := strings.Replace(manyObservanceObject("expensive", 40, 0, "FREQ=WEEKLY;COUNT=4"), "DTSTAMP:", "SUMMARY:match\r\nDTSTAMP:", 1)
	cheap := buildCalendarObject(buildVEvent("other", "DTSTART:20240105T093000Z", "SUMMARY:other"))
	h := limitsTestServer(t, &config.Config{}, 0)
	events := h.store.Events.(*fakeEventRepo)
	events.events["1:expensive"] = &store.Event{ID: 1, CalendarID: 1, UID: "expensive", ResourceName: "expensive", ETag: "e1", LastModified: limitsFixtureModified, RawICAL: expensive}
	events.events["1:other"] = &store.Event{ID: 2, CalendarID: 1, UID: "other", ResourceName: "other", ETag: "e2", LastModified: limitsFixtureModified, RawICAL: cheap}
	useTimezoneOnsets(t, ical.MaxHeldOnsets)

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(`<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data><C:expand start="20240101T000000Z" end="20240301T000000Z"/></C:calendar-data></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT">
    <C:prop-filter name="SUMMARY"><C:text-match>match</C:text-match></C:prop-filter>
  </C:comp-filter></C:comp-filter></C:filter>
</C:calendar-query>`))
	req.Header.Set("Depth", "1")
	ctx := withDAVRequestState(auth.WithUser(req.Context(), &store.User{ID: 1}))
	// The request's pool is the first caller's sizing: one too small for the
	// expensive event's zone.
	davRequestStateFromContext(ctx).requestWork(ctx, 1_000_000)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(ctx))

	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/calendars/1/expensive.ics")
	ms.responseForHref(t, "/dav/calendars/1/expensive.ics").assertPropStatus(t, qn(namespaceCalDAV, "calendar-data"), http.StatusOK)
}

// RFC 4791 §7.8: the DAV:number-of-matches-within-limits postcondition
// outranks the byte ceiling across pages too. With the limit at 256 and 257
// readable matches, the first page's responses pass the ceiling before the
// 257th match is reached on the next page; the query stops building but keeps
// counting, and answers 403 rather than 507. One match fewer is the 507.
func TestCalendarQueryCountsMatchesPastTheByteCeilingAcrossPages(t *testing.T) {
	for _, filter := range []struct{ name, body string }{
		{name: "matched without objects", body: `<C:comp-filter name="VCALENDAR"/>`},
		{name: "matched by object", body: `<C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter>`},
	} {
		query := `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <C:filter>` + filter.body + `</C:filter>
</C:calendar-query>`
		for _, tc := range []struct {
			events int
			status int
		}{{events: 257, status: http.StatusForbidden}, {events: 256, status: http.StatusInsufficientStorage}} {
			t.Run(fmt.Sprintf("%s/%d events", filter.name, tc.events), func(t *testing.T) {
				cfg := byteBudgetConfig(3000)
				cfg.DAV.MaxMultistatusResponses = 256
				h, _ := largeEventServer(t, cfg, tc.events, 4000)

				rr := limitsReportRequest(t, h, query)

				if rr.Code != tc.status {
					t.Fatalf("status = %d, want %d; body: %s", rr.Code, tc.status, rr.Body.String())
				}
				if tc.status == http.StatusForbidden && !strings.Contains(rr.Body.String(), "number-of-matches-within-limits") {
					t.Fatalf("403 without the postcondition: %s", rr.Body.String())
				}
			})
		}
	}
}

// birthdayMemoryServer serves user 1's birthday collection generated from
// contacts cards in address book 5, under a ceiling of maxBytes.
func birthdayMemoryServer(contacts, maxBytes int) *DavServer {
	created := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)
	stored := make(map[string]*store.Contact, contacts)
	for i := range contacts {
		uid := fmt.Sprintf("person-%04d", i)
		contact := birthdayContact(uid, time.Date(1990, 5, 15, 0, 0, 0, 0, time.UTC), created)
		contact.ID = int64(i + 1)
		stored["5:"+uid] = contact
	}
	h := birthdaySyncServer(store.AddressBook{ID: 5, UserID: 1, Name: "Contacts", CTag: 4, UpdatedAt: created}, stored)
	h.cfg = byteBudgetConfig(maxBytes)
	return h
}

func birthdayReport(h *DavServer, depth, body string) *httptest.ResponseRecorder {
	return serveDirectAs(h, &store.User{ID: 1}, "REPORT", birthdayCalendarHref(), depth, body)
}

const birthdayExpandProp = `<D:prop><D:getetag/><C:calendar-data><C:expand start="19900101T000000Z" end="20900101T000000Z"/></C:calendar-data></D:prop>`

func birthdayMultigetBody(hrefs int, href string) string {
	var body strings.Builder
	body.WriteString(`<?xml version="1.0" encoding="utf-8"?><C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` + birthdayExpandProp)
	for range hrefs {
		body.WriteString(`<D:href>` + href + `</D:href>`)
	}
	body.WriteString(`</C:calendar-multiget>`)
	return body.String()
}

// RFC 4791 §7.9 owes a response per href, but a generated birthday is
// generated, projected and finished once however many hrefs name it, and
// each further href is answered from that build. Thousands of copies of one
// href answer 507 at the ceiling having built the event once -- costing what
// a multiget of that href alone costs -- and, under a ceiling they fit, every
// copy carries the same data.
func TestBirthdayMultigetBuildsARepeatedHrefOnce(t *testing.T) {
	href := calendarObjectHref(birthdayCalendarHref(), birthdayEventUID(5, "person-0000"))

	single := birthdayMemoryServer(1, 32*1024)
	once := allocatedDuring(func() {
		if rr := birthdayReport(single, "1", birthdayMultigetBody(1, href)); rr.Code != http.StatusMultiStatus {
			t.Fatalf("one href = %d: %s", rr.Code, rr.Body.String())
		}
	})
	repeated := birthdayMemoryServer(1, 32*1024)
	var rr *httptest.ResponseRecorder
	many := allocatedDuring(func() { rr = birthdayReport(repeated, "1", birthdayMultigetBody(3000, href)) })
	assertBareInsufficientStorage(t, rr)
	// Parsing and resolving 3,000 hrefs costs a few megabytes of its own;
	// building each copy's expansion of a century costs hundreds.
	if many > once+(16<<20) {
		t.Fatalf("3,000 copies of one href allocated %d KB against %d KB for one: the event was built per href", many>>10, once>>10)
	}

	roomy := birthdayMemoryServer(1, defaultMaxMultistatusBytes)
	ms := decodeMultistatus(t, birthdayReport(roomy, "1", birthdayMultigetBody(300, href)))
	if len(ms.Responses) != 300 {
		t.Fatalf("responses = %d, want one per href", len(ms.Responses))
	}
	data := qn(namespaceCalDAV, "calendar-data")
	first := propText(t, ms.Responses[0], data)
	for _, resp := range ms.Responses {
		if propText(t, resp, data) != first {
			t.Fatal("copies of one href carry different data")
		}
	}
}

// A calendar-query or initial sync-collection over the generated birthday
// collection generates, projects and charges one event at a time, and stops
// building at the ceiling: a thousand contacts whose expansions together pass
// it by far cost a bounded answer, not the whole collection built first.
func TestBirthdayReportsStopBuildingAtTheByteCeiling(t *testing.T) {
	for _, tc := range []struct{ name, depth, body string }{
		{name: "calendar-query", depth: "1", body: `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` + birthdayExpandProp + `
  <C:filter><C:comp-filter name="VCALENDAR"/></C:filter>
</C:calendar-query>`},
		{name: "sync-collection", depth: "", body: initialSyncBody(`<D:getetag/><C:calendar-data><C:expand start="19900101T000000Z" end="20900101T000000Z"/></C:calendar-data>`, "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := birthdayMemoryServer(1000, 64*1024)
			var rr *httptest.ResponseRecorder
			allocated := allocatedDuring(func() { rr = birthdayReport(h, tc.depth, tc.body) })

			assertBareInsufficientStorage(t, rr)
			if allocated > 24<<20 {
				t.Fatalf("the report allocated %d MB answering a 64 KB ceiling: it built the collection past the ceiling", allocated>>20)
			}
		})
	}
}

// A birthday's resource name is spelled from its contact's UID, and a UID
// holding slashes or dot segments (team/../alice) would make a name no href
// reaches: listed, but never fetched. The slash is percent-encoded in the
// name, so the href the collection lists is fetched by GET and answered by
// calendar-multiget.
func TestBirthdayOfAUIDWithPathSegmentsRoundTrips(t *testing.T) {
	created := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)
	contact := birthdayContact("team/../alice", time.Date(1990, 5, 15, 0, 0, 0, 0, time.UTC), created)
	h := birthdaySyncServer(store.AddressBook{ID: 5, UserID: 1, Name: "Contacts", CTag: 4, UpdatedAt: created}, map[string]*store.Contact{"5:team/../alice": contact})
	user := &store.User{ID: 1}

	listed := decodeMultistatus(t, serveDirectAs(h, user, "PROPFIND", birthdayCalendarHref(), "1", getetagPropfind)).hrefs()
	var href string
	for _, candidate := range listed {
		if candidate != birthdayCalendarHref() {
			href = candidate
		}
	}
	if href == "" {
		t.Fatalf("the collection lists no birthday: %v", listed)
	}
	if !addressableMemberName(birthdayEventUID(5, "team/../alice")) {
		t.Fatalf("resource name %q has no path of its own", birthdayEventUID(5, "team/../alice"))
	}

	get := serveDirectAs(h, user, http.MethodGet, href, "", "")
	if get.Code != http.StatusOK || !strings.Contains(get.Body.String(), "X-CALCARD-CONTACT-UID:team/../alice") {
		t.Fatalf("GET %s = %d:\n%s", href, get.Code, get.Body.String())
	}

	multiget := `<?xml version="1.0" encoding="utf-8"?><C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/><C:calendar-data/></D:prop><D:href>` + href + `</D:href></C:calendar-multiget>`
	ms := decodeMultistatus(t, serveDirectAs(h, user, "REPORT", birthdayCalendarHref(), "1", multiget))
	ms.assertHrefs(t, href)
	if data := propText(t, ms.Responses[0], qn(namespaceCalDAV, "calendar-data")); !strings.Contains(data, "team/../alice") {
		t.Fatalf("multiget of %s answered other data:\n%s", href, data)
	}
}

// expandDuplicateRefsServer is expandPropertyServer with a dead property on
// calendar 1 holding refs copies of one href to its event.
func expandDuplicateRefsServer(refs, maxBytes int) (*DavServer, *store.User, *fakeEventRepo) {
	h, user := expandPropertyServer()
	h.cfg = byteBudgetConfig(maxBytes)
	h.store.DeadProperties = &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
		"/dav/calendars/1": {
			"urn:example:custom\x00links": {
				ResourcePath: "/dav/calendars/1",
				NamespaceURI: "urn:example:custom",
				LocalName:    "links",
				InnerXML:     strings.Repeat(`<D:href xmlns:D="DAV:">/dav/calendars/1/event.ics</D:href>`, refs),
			},
		},
	}}
	return h, user, h.store.Events.(*fakeEventRepo)
}

const expandLinksBody = `<?xml version="1.0" encoding="utf-8"?>
<D:expand-property xmlns:D="DAV:">
  <D:property name="links" namespace="urn:example:custom">
    <D:property name="getetag" namespace="DAV:"/>
    <D:property name="displayname" namespace="DAV:"/>
  </D:property>
</D:expand-property>`

// RFC 3253 §3.8 replaces each href with a response for the resource it
// names. A resource many hrefs name is read and built once, every copy is
// answered from that build, and the report stops at the byte ceiling as the
// copies are charged rather than holding them all until the answer is
// encoded.
func TestExpandPropertyReadsARepeatedReferenceOnceAndStopsAtTheCeiling(t *testing.T) {
	h, user, events := expandDuplicateRefsServer(1, defaultMaxMultistatusBytes)
	ms := decodeMultistatus(t, runExpandProperty(t, h, user, "/dav/calendars/1/", expandLinksBody))
	links := ms.responseForHref(t, "/dav/calendars/1/").assertPropStatus(t, qn("urn:example:custom", "links"), http.StatusOK)
	responseFromElement(t, assertSoleChild(t, links, davQN("response"))).assertPropValue(t, davQN("getetag"), http.StatusOK, `"e1"`)
	oneRead := events.resourceLookupCount

	h, user, events = expandDuplicateRefsServer(2000, defaultMaxMultistatusBytes)
	ms = decodeMultistatus(t, runExpandProperty(t, h, user, "/dav/calendars/1/", expandLinksBody))
	links = ms.responseForHref(t, "/dav/calendars/1/").assertPropStatus(t, qn("urn:example:custom", "links"), http.StatusOK)
	if len(links.Children) != 2000 {
		t.Fatalf("expanded %d hrefs, want 2000", len(links.Children))
	}
	if events.resourceLookupCount != oneRead {
		t.Fatalf("2,000 copies of one href read the event %d times, want %d: once", events.resourceLookupCount, oneRead)
	}

	// The stored hrefs (about 116 KB) fit a 160 KB ceiling, which bounds the
	// values expanded as well; the copies substituted for them do not.
	h, user, events = expandDuplicateRefsServer(2000, 160*1024)
	rr := runExpandProperty(t, h, user, "/dav/calendars/1/", expandLinksBody)
	if rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507 at the ceiling: %s", rr.Code, rr.Body.String())
	}
	if events.resourceLookupCount != oneRead {
		t.Fatalf("the refused report read the event %d times, want %d", events.resourceLookupCount, oneRead)
	}
}

// A birthday initial sync-collection generates each event only once the one
// before it is built and charged, so a ceiling the first response already
// passes stops the report having generated one event, not a whole run of
// them: answering 256 contacts costs about what answering one does. (A
// calendar-query generates and judges every event whatever the ceiling, to
// count its matches for RFC 4791 §7.8, but likewise holds one unbuilt event
// at a time.)
func TestBirthdaySyncGeneratesOneEventAtATime(t *testing.T) {
	body := initialSyncBody(`<D:getetag/><C:calendar-data><C:expand start="19900101T000000Z" end="20900101T000000Z"/></C:calendar-data>`, "")
	measure := func(contacts int) uint64 {
		h := birthdayMemoryServer(contacts, 600)
		var rr *httptest.ResponseRecorder
		allocated := allocatedDuring(func() { rr = birthdayReport(h, "", body) })
		assertBareInsufficientStorage(t, rr)
		return allocated
	}
	one, many := measure(1), measure(multistatusPageSize)
	// Reading and naming 256 contacts costs some tens of KB; generating 256
	// events costs hundreds.
	if many > one+(192<<10) {
		t.Fatalf("256 contacts allocated %d KB against %d KB for one: events were generated past the ceiling", many>>10, one>>10)
	}
}
