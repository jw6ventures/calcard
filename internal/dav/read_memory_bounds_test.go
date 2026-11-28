package dav

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// largeEventsServer is expandPropertyServer with calendar 1 holding count
// events whose stored objects are each about size octets.
func largeEventsServer(count, size int) (*DavServer, *store.User, *fakeEventRepo) {
	h, user := expandPropertyServer()
	events := h.store.Events.(*fakeEventRepo)
	clear(events.events)
	pad := "X-PAD:" + strings.Repeat("x", 64)
	lines := []string{"DTSTART:20260105T090000Z", "DURATION:PT1H"}
	for range size / (len(pad) + 2) {
		lines = append(lines, pad)
	}
	for i := 1; i <= count; i++ {
		uid := fmt.Sprintf("event-%03d", i)
		events.events["1:"+uid] = &store.Event{ID: int64(i), CalendarID: 1, UID: uid, ResourceName: uid, ETag: uid,
			RawICAL: buildCalendarObject(buildVEvent(uid, lines...))}
	}
	return h, user, events
}

const expandCalendarDataBody = `<?xml version="1.0" encoding="utf-8"?>
<D:expand-property xmlns:D="DAV:">
  <D:property name="getetag" namespace="DAV:"/>
  <D:property name="calendar-data" namespace="urn:ietf:params:xml:ns:caldav"/>
</D:expand-property>`

// RFC 3253 §3.8 reports the named properties of the target and of every
// member the Depth header reaches. A Depth: infinity report selecting
// calendar-data over a calendar of large objects is charged as its top-level
// responses are built: it stops at the multistatus ceiling with 507, having
// read the members as metadata and their bodies only in capped batches, up to
// the ceiling and one batch past it, rather than every body in the calendar.
func TestExpandPropertyDepthInfinityStopsAtTheCeilingReadingBoundedBodies(t *testing.T) {
	const maxBytes = 256 << 10
	h, user, events := largeEventsServer(200, 16<<10)
	h.cfg = byteBudgetConfig(maxBytes)

	rr := serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/1/", "infinity", expandCalendarDataBody)
	if rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("status = %d, want 507 past the ceiling: %.300s", rr.Code, rr.Body.String())
	}
	if events.bodyPageLookupCount != 0 || events.listForCalendarCalls != 0 {
		t.Fatalf("pages read with bodies = %d, whole-calendar reads = %d; want members paged as metadata",
			events.bodyPageLookupCount, events.listForCalendarCalls)
	}
	read := 0
	for _, batch := range events.bodyBatchBytes {
		if batch > maxBytes {
			t.Fatalf("one body batch read %d octets, past the %d-octet cap", batch, maxBytes)
		}
		read += batch
	}
	if read > 2*maxBytes {
		t.Fatalf("bodies read = %d octets over %d batches, want at most the ceiling and one batch (%d)", read, len(events.bodyBatchBytes), 2*maxBytes)
	}

	// The same report under a ceiling it fits is answered whole.
	h, user, _ = largeEventsServer(4, 16<<10)
	h.cfg = byteBudgetConfig(maxBytes)
	ms := decodeMultistatus(t, serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/1/", "infinity", expandCalendarDataBody))
	if len(ms.Responses) != 5 {
		t.Fatalf("answered %d responses, want the calendar and its four members", len(ms.Responses))
	}
}

// expandSharedCollectionServer holds calendar 1, whose dead property links
// names calendar 2 twice, and calendar 2, whose dead property members names
// its two events.
func expandSharedCollectionServer(maxResponses int) (*DavServer, *store.User) {
	h, user := expandPropertyServer()
	h.cfg = byteBudgetConfig(defaultMaxMultistatusBytes)
	h.cfg.DAV.MaxMultistatusResponses = maxResponses
	calendars := h.store.Calendars.(*fakeCalendarRepo)
	calendars.accessible = append(calendars.accessible, store.CalendarAccess{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Shared", UpdatedAt: store.Now()}, Editor: true})
	events := h.store.Events.(*fakeEventRepo)
	for _, uid := range []string{"a", "b"} {
		events.events["2:"+uid] = &store.Event{ID: int64(len(events.events) + 10), CalendarID: 2, UID: uid, ResourceName: uid, ETag: uid,
			RawICAL: buildCalendarObject(buildVEvent(uid))}
	}
	href := func(path string) string { return `<D:href xmlns:D="DAV:">` + path + `</D:href>` }
	h.store.DeadProperties = &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
		"/dav/calendars/1": {"urn:example:custom\x00links": {ResourcePath: "/dav/calendars/1", NamespaceURI: "urn:example:custom", LocalName: "links",
			InnerXML: href("/dav/calendars/2/") + href("/dav/calendars/2/")}},
		"/dav/calendars/2": {"urn:example:custom\x00members": {ResourcePath: "/dav/calendars/2", NamespaceURI: "urn:example:custom", LocalName: "members",
			InnerXML: href("/dav/calendars/2/a.ics") + href("/dav/calendars/2/b.ics")}},
	}}
	return h, user
}

const expandSharedCollectionBody = `<?xml version="1.0" encoding="utf-8"?>
<D:expand-property xmlns:D="DAV:">
  <D:property name="links" namespace="urn:example:custom">
    <D:property name="members" namespace="urn:example:custom">
      <D:property name="getetag" namespace="DAV:"/>
    </D:property>
  </D:property>
</D:expand-property>`

// A collection two hrefs name is expanded once and its expansion reused for
// the second, but the answer carries it twice, nested responses and all:
// calendar 1, then calendar 2 with its two members under each href, is seven
// DAV:response elements. Each reuse reserves every response it holds, so a
// limit of six refuses the report as building it twice would.
func TestExpandPropertyReusedExpansionReservesItsNestedResponses(t *testing.T) {
	h, user := expandSharedCollectionServer(7)
	ms := decodeMultistatus(t, runExpandProperty(t, h, user, "/dav/calendars/1/", expandSharedCollectionBody))
	links := ms.responseForHref(t, "/dav/calendars/1/").assertPropStatus(t, qn("urn:example:custom", "links"), http.StatusOK)
	if len(links.Children) != 2 {
		t.Fatalf("links expanded into %d responses, want 2", len(links.Children))
	}

	h, user = expandSharedCollectionServer(6)
	if rr := runExpandProperty(t, h, user, "/dav/calendars/1/", expandSharedCollectionBody); rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("seven responses under a limit of six answered %d, want 507: %.300s", rr.Code, rr.Body.String())
	}
}

// deadPropertyMemberServer is largeEventsServer with a dead property note on
// every member, size octets long, and another, other, the requests below
// never name.
func deadPropertyMemberServer(count, size int) (*DavServer, *store.User, *fakeDeadPropertyRepo) {
	h, user, _ := largeEventsServer(count, 0)
	dead := &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{}}
	for i := 1; i <= count; i++ {
		path := fmt.Sprintf("/dav/calendars/1/event-%03d", i)
		dead.properties[path] = map[string]store.DeadProperty{
			"urn:example:custom\x00note":  {ResourcePath: path, NamespaceURI: "urn:example:custom", LocalName: "note", InnerXML: strings.Repeat("n", size)},
			"urn:example:custom\x00other": {ResourcePath: path, NamespaceURI: "urn:example:custom", LocalName: "other", InnerXML: strings.Repeat("o", 4096)},
		}
	}
	h.store.DeadProperties = dead
	return h, user, dead
}

// Decorating a PROPFIND or REPORT response reads only the dead properties the
// selection can be answered with -- a DAV:prop answers a stored property only
// under a name it requests -- and no more of their values than the answer's
// byte budget has left: values past it cannot fit the multistatus, so the
// request is refused with 507 rather than reading them all.
func TestDecorationReadsOnlyRequestedDeadPropertiesWithinTheBudget(t *testing.T) {
	const maxBytes = 64 << 10
	note := []store.QName{{NamespaceURI: "urn:example:custom", LocalName: "note"}}
	propfindBody := `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:" xmlns:X="urn:example:custom"><D:prop><D:getetag/><X:note/></D:prop></D:propfind>`
	queryBody := `<?xml version="1.0" encoding="utf-8"?><C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:X="urn:example:custom">` +
		`<D:prop><D:getetag/><X:note/></D:prop><C:filter><C:comp-filter name="VCALENDAR"/></C:filter></C:calendar-query>`
	for _, tt := range []struct {
		name, method, depth, body string
	}{
		{"PROPFIND", "PROPFIND", "1", propfindBody},
		{"calendar-query", "REPORT", "1", queryBody},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h, user, dead := deadPropertyMemberServer(8, 16)
			h.cfg = byteBudgetConfig(maxBytes)
			ms := decodeMultistatus(t, serveDirectAs(h.ServeHTTP, user, tt.method, "/dav/calendars/1/", tt.depth, tt.body))
			ms.responseForHref(t, "/dav/calendars/1/event-001.ics").assertPropValue(t, qn("urn:example:custom", "note"), http.StatusOK, strings.Repeat("n", 16))
			if len(dead.selectedNames) == 0 {
				t.Fatalf("dead properties were not read through the selected read")
			}
			for i, names := range dead.selectedNames {
				if !slices.Equal(names, note) {
					t.Fatalf("dead property read %d selected %v, want only %v", i, names, note)
				}
				if capBytes := dead.selectedMaxBytes[i]; capBytes <= 0 || capBytes > maxBytes {
					t.Fatalf("dead property read %d capped at %d octets, want within the %d-octet budget", i, capBytes, maxBytes)
				}
			}
			if dead.returnedBytes != 8*16 {
				t.Fatalf("dead property values read = %d octets, want the eight requested notes alone (%d)", dead.returnedBytes, 8*16)
			}

			// Notes that together pass the ceiling stop the read at it.
			h, user, dead = deadPropertyMemberServer(64, 4<<10)
			h.cfg = byteBudgetConfig(maxBytes)
			rr := serveDirectAs(h.ServeHTTP, user, tt.method, "/dav/calendars/1/", tt.depth, tt.body)
			if rr.Code != http.StatusInsufficientStorage {
				t.Fatalf("status = %d, want 507 for notes past the ceiling: %.300s", rr.Code, rr.Body.String())
			}
			if dead.returnedBytes > maxBytes {
				t.Fatalf("dead property values read = %d octets, past the %d-octet ceiling", dead.returnedBytes, maxBytes)
			}
		})
	}
}

// A free-busy report (RFC 4791 §7.10) pages the calendar as metadata and
// reads the stored objects it is allowed to in batches capped at the report
// body batch size, reducing each to its periods before the next batch is
// read, rather than loading every candidate's body at once.
func TestFreeBusyReadsBodiesInCappedBatches(t *testing.T) {
	const maxBytes = 32 << 10
	h, user, events := largeEventsServer(40, 8<<10)
	h.cfg = byteBudgetConfig(maxBytes)
	body := `<?xml version="1.0" encoding="utf-8"?><C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav">` +
		`<C:time-range start="20260101T000000Z" end="20260201T000000Z"/></C:free-busy-query>`
	rr := serveDirectAs(h.ServeHTTP, user, "REPORT", "/dav/calendars/1/", "1", body)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %.300s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "FREEBUSY:20260105T090000Z/20260105T100000Z") {
		t.Fatalf("free-busy did not publish the events' period:\n%s", rr.Body.String())
	}
	if events.bodyPageLookupCount != 0 || events.listForCalendarCalls != 0 {
		t.Fatalf("pages read with bodies = %d, whole-calendar reads = %d; want metadata pages", events.bodyPageLookupCount, events.listForCalendarCalls)
	}
	if len(events.bodyBatchBytes) < 10 {
		t.Fatalf("bodies read in %d batches, want batches of at most %d octets", len(events.bodyBatchBytes), maxBytes)
	}
	total := 0
	for _, batch := range events.bodyBatchBytes {
		if batch > maxBytes {
			t.Fatalf("one body batch read %d octets, past the %d-octet cap", batch, maxBytes)
		}
		total += batch
	}
	if total < 40*(8<<10)-40*1024 {
		t.Fatalf("bodies read = %d octets, want every event's", total)
	}
}
