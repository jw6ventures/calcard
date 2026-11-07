package dav

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC4791_ReportCalendarData_ReturnsValidICalendar(t *testing.T) {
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
				RawICAL:    "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:event\r\nSUMMARY:Test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop>
    <C:calendar-data/>
  </D:prop>
  <D:href>/dav/calendars/1/event.ics</D:href>
</C:calendar-multiget>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	// The payload must be the value of CALDAV:calendar-data in the requested
	// resource's own 200 propstat. Searching the whole multistatus for the
	// iCalendar text would also pass on data carried by another resource, by a
	// different property, or by a DAV:responsedescription.
	data := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/event.ics").
		assertPropStatus(t, calQN("calendar-data"), http.StatusOK).
		Value()

	if !strings.HasPrefix(data, "BEGIN:VCALENDAR") || !strings.HasSuffix(strings.TrimSpace(data), "END:VCALENDAR") {
		t.Errorf("calendar-data must be a complete VCALENDAR object, got %q", data)
	}
	if !strings.Contains(data, "UID:event") {
		t.Errorf("calendar-data must include the stored component data, got %q", data)
	}
}

func TestRFC4791_CalendarQuery_CalendarDataComponentFiltering_Works(t *testing.T) {
	start := time.Date(2024, 6, 1, 9, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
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
				RawICAL:    "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:event\r\nDTSTART:20240601T090000Z\r\nDTEND:20240601T100000Z\r\nSUMMARY:Filtered\r\nDESCRIPTION:Should be removed\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
				DTStart:    &start,
				DTEnd:      &end,
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop>
    <C:calendar-data>
      <C:comp name="VCALENDAR">
        <C:comp name="VEVENT">
          <C:prop name="DTSTART"/>
          <C:prop name="DTEND"/>
          <C:prop name="UID"/>
        </C:comp>
      </C:comp>
    </C:calendar-data>
  </D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT"/>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	// Both halves are asserted against the value of CALDAV:calendar-data in the
	// matching resource's 200 propstat. The negative half is the reason this
	// matters: SUMMARY and DESCRIPTION absent from the whole body proves nothing
	// about whether they were projected out of this property in particular.
	data := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/event.ics").
		assertPropStatus(t, calQN("calendar-data"), http.StatusOK).
		Value()

	for _, want := range []string{"DTSTART", "DTEND", "UID:event"} {
		if !strings.Contains(data, want) {
			t.Errorf("calendar-data must include the requested property %s, got %q", want, data)
		}
	}
	for _, unwanted := range []string{"SUMMARY:", "DESCRIPTION:"} {
		if strings.Contains(data, unwanted) {
			t.Errorf("calendar-data must omit the unrequested property %s, got %q", unwanted, data)
		}
	}
}

// Sections 7.6 and 9.6: a calendar-data projection returns only the components
// and properties the request named, inside the VCALENDAR wrapper.
//
// What the projected VEVENT carries is asserted as an exact set. The stored
// resource is a valid calendar object resource — RFC 5545 §3.6.1 makes DTSTAMP
// and DTSTART required of a VEVENT — and the projection drops both, because the
// request named neither. §9.6 permits precisely that: returned calendar data
// "MAY be invalid per their media type specification if the
// CALDAV:calendar-data XML element part of the calendaring REPORT request did
// not specify required properties (e.g., UID, DTSTAMP, etc.)". The absent pair
// is therefore conformant, and a server adding back properties the client did
// not ask for would be the deviation.
func TestRFC4791_PartialCalendarDataRetrieval(t *testing.T) {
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
				RawICAL: buildCalendarObject(buildVEvent("event",
					"SUMMARY:Test Event", "DESCRIPTION:Long description here")),
				ETag: "e",
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// §9.6.1: the projection is spelled as nested CALDAV:comp elements. The
	// second body names the inner component alone, which the returned object
	// must still wrap in its VCALENDAR.
	bodies := map[string]string{
		"comp nested under VCALENDAR": `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
    <C:calendar-data>
      <C:comp name="VCALENDAR">
        <C:comp name="VEVENT">
          <C:prop name="SUMMARY"/>
          <C:prop name="UID"/>
        </C:comp>
      </C:comp>
    </C:calendar-data>
  </D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT"/>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`,
		"comp naming VEVENT alone": `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
    <C:calendar-data>
      <C:comp name="VEVENT">
        <C:prop name="SUMMARY"/>
        <C:prop name="UID"/>
      </C:comp>
    </C:calendar-data>
  </D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT"/>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`,
	}

	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
			req.Header.Set("Depth", "1")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Report(rr, req)

			data := decodeMultistatus(t, rr).
				responseForHref(t, "/dav/calendars/1/event.ics").
				assertPropStatus(t, calQN("calendar-data"), http.StatusOK).
				Value()

			root, err := parseICalendarObject(data)
			if err != nil {
				t.Fatalf("projected calendar-data does not parse: %v; value:\n%s", err, data)
			}
			if got := componentNames(t, data); !slices.Equal(got, []string{"VEVENT"}) {
				t.Fatalf("top-level components = %v, want [VEVENT]; value:\n%s", got, data)
			}
			if len(root.properties) != 0 {
				t.Errorf("VCALENDAR carries unrequested properties %v; value:\n%s", root.properties, data)
			}
			assertICalendarComponentProperties(t, data, "VEVENT", map[string]string{
				"UID":     "event",
				"SUMMARY": "Test Event",
			})
		})
	}
}

// assertICalendarObject parses value and asserts the iCalendar object frame:
// one VCALENDAR carrying exactly one VERSION and one PRODID of its own, per
// RFC 5545 §3.6, wrapping exactly the given top-level components in order.
func assertICalendarObject(t *testing.T, value string, wantComponents ...string) {
	t.Helper()
	analysis, err := analyzeICalendar(value)
	if err != nil {
		t.Fatalf("calendar-data is not a parseable iCalendar object: %v; value:\n%s", err, value)
	}
	got := make([]string, 0, len(analysis.Components))
	for _, component := range analysis.Components {
		got = append(got, component.Type)
	}
	if strings.Join(got, ",") != strings.Join(wantComponents, ",") {
		t.Errorf("calendar-data top-level components = %v, want %v; value:\n%s", got, wantComponents, value)
	}
	calendarProperties := icalendarPropertiesIn(t, value, "VCALENDAR")
	for _, required := range []string{"VERSION", "PRODID"} {
		if n := len(calendarProperties[required]); n != 1 {
			t.Errorf("VCALENDAR carries %d %s properties of its own, want exactly 1 (RFC 5545 §3.6); value:\n%s",
				n, required, value)
		}
	}
}

// assertICalendarComponentProperties asserts the named top-level component
// carries exactly these properties and values. The set is exact because that is
// what makes a projection assertable: a property the request did not name is as
// much a defect as a missing one, and a containment check sees neither.
func assertICalendarComponentProperties(t *testing.T, value, component string, want map[string]string) {
	t.Helper()
	got := make([]string, 0, len(want))
	for name, values := range icalendarPropertiesIn(t, value, "VCALENDAR", component) {
		for _, propertyValue := range values {
			got = append(got, name+":"+propertyValue)
		}
	}
	expected := make([]string, 0, len(want))
	for name, propertyValue := range want {
		expected = append(expected, name+":"+propertyValue)
	}
	sort.Strings(got)
	sort.Strings(expected)
	if strings.Join(got, ", ") != strings.Join(expected, ", ") {
		t.Errorf("%s carries [%s], want [%s]; value:\n%s",
			component, strings.Join(got, ", "), strings.Join(expected, ", "), value)
	}
}

// icalendarPropertiesIn indexes the parsed property values declared directly
// inside every component matching path. A malformed value fails the test rather
// than being walked line by line: this helper reads server output, and a
// partial walk would let an invalid projection satisfy semantic assertions.
func icalendarPropertiesIn(t *testing.T, value string, path ...string) map[string][]string {
	t.Helper()
	properties := make(map[string][]string)
	root, err := parseICalendarObject(value)
	if err != nil {
		t.Fatalf("server returned malformed iCalendar data: %v; value:\n%s", err, value)
	}
	if len(path) == 0 || !strings.EqualFold(path[0], root.name) {
		return properties
	}
	nodes := []*icalNode{root}
	for _, name := range path[1:] {
		var children []*icalNode
		for _, node := range nodes {
			for _, child := range node.children {
				if strings.EqualFold(child.name, name) {
					children = append(children, child)
				}
			}
		}
		nodes = children
	}
	for _, node := range nodes {
		for _, property := range node.properties {
			properties[property.name] = append(properties[property.name], property.value)
		}
	}
	return properties
}

// Section 9.6.6: limit-recurrence-set
func TestRFC4791_LimitRecurrenceSetInCalendarData(t *testing.T) {
	start := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:recurring": {
				CalendarID: 1,
				UID:        "recurring",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:recurring\r\nDTSTART:20240101T100000Z\r\nRRULE:FREQ=DAILY;COUNT=30\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
				DTStart:    &start,
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// RFC 4791 Section 9.6.6: limit-recurrence-set restricts recurring events to time range
	body := `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop>
    <C:calendar-data>
      <C:limit-recurrence-set start="20240101T000000Z" end="20240110T235959Z"/>
    </C:calendar-data>
  </D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT"/>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	el := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/recurring.ics").
		assertPropStatus(t, calQN("calendar-data"), http.StatusOK)
	value, err := scalarText(el)
	if err != nil {
		t.Fatal(err)
	}

	// §9.6.6 returns the master component and the overrides impacting the range.
	// This resource carries no override, so the master comes back as it stands:
	// the element narrows a recurrence set, it does not expand one, and the
	// RRULE is what still describes it.
	properties := icalendarPropertiesIn(t, value, "VCALENDAR", "VEVENT")
	if got := properties["RRULE"]; len(got) != 1 || got[0] != "FREQ=DAILY;COUNT=30" {
		t.Errorf("master RRULE = %v, want the stored rule; value:\n%s", got, value)
	}
	if got := properties["DTSTART"]; len(got) != 1 || got[0] != "20240101T100000Z" {
		t.Errorf("master DTSTART = %v, want the unexpanded one; value:\n%s", got, value)
	}
	if got := properties["RECURRENCE-ID"]; len(got) != 0 {
		t.Errorf("limit-recurrence-set synthesized RECURRENCE-ID %v, which is expand's job; value:\n%s", got, value)
	}
}

// Section 9.6.5: expand
func TestRFC4791_ExpandRecurringEventsInCalendarData(t *testing.T) {
	start := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:recurring": {
				CalendarID: 1,
				UID:        "recurring",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:recurring\r\nDTSTART:20240101T100000Z\r\nRRULE:FREQ=DAILY;COUNT=5\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
				DTStart:    &start,
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	// RFC 4791 Section 9.6.5: expand converts recurring events to individual instances
	body := `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop>
    <C:calendar-data>
      <C:expand start="20240101T000000Z" end="20240110T235959Z"/>
    </C:calendar-data>
  </D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VEVENT"/>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	el := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/recurring.ics").
		assertPropStatus(t, calQN("calendar-data"), http.StatusOK)
	value, err := scalarText(el)
	if err != nil {
		t.Fatal(err)
	}

	// §9.6.5: one component per instance, each carrying the RECURRENCE-ID that
	// names it, and no recurrence property left to describe a set.
	properties := icalendarPropertiesIn(t, value, "VCALENDAR", "VEVENT")
	wantStarts := []string{
		"20240101T100000Z", "20240102T100000Z", "20240103T100000Z",
		"20240104T100000Z", "20240105T100000Z",
	}
	if !slices.Equal(properties["DTSTART"], wantStarts) {
		t.Errorf("expanded DTSTARTs = %v, want %v; value:\n%s", properties["DTSTART"], wantStarts, value)
	}
	if !slices.Equal(properties["RECURRENCE-ID"], wantStarts) {
		t.Errorf("expanded RECURRENCE-IDs = %v, want one per instance; value:\n%s",
			properties["RECURRENCE-ID"], value)
	}
	if got := properties["RRULE"]; len(got) != 0 {
		t.Errorf("expanded output still carries RRULE %v, which §9.6.5 forbids; value:\n%s", got, value)
	}
}

// Section 9.6.7: limit-freebusy-set
//
// The element trims the FREEBUSY period values of a returned VFREEBUSY to those
// intersecting the range, and drops a property left holding none. Driven through
// the handler because the transform reads a stored resource, and a REPORT is the
// only way a client reaches it.
func TestRFC4791_LimitFreeBusySetInCalendarData(t *testing.T) {
	start := time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)
	h := &DavServer{store: &store.Store{
		Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{{
			Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"},
			Editor:   true,
		}}},
		Events: &fakeEventRepo{events: map[string]*store.Event{
			"1:busy": {
				CalendarID: 1,
				UID:        "busy",
				RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VFREEBUSY\r\nUID:busy\r\n" +
					"DTSTART:20240601T000000Z\r\nDTEND:20240605T000000Z\r\n" +
					"FREEBUSY:20240601T090000Z/20240601T100000Z\r\n" +
					"FREEBUSY:20240604T090000Z/20240604T100000Z\r\n" +
					"END:VFREEBUSY\r\nEND:VCALENDAR\r\n",
				ETag:    "e",
				DTStart: &start,
			},
		}},
	}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop>
    <C:calendar-data>
      <C:limit-freebusy-set start="20240601T000000Z" end="20240602T000000Z"/>
    </C:calendar-data>
  </D:prop>
  <C:filter>
    <C:comp-filter name="VCALENDAR">
      <C:comp-filter name="VFREEBUSY"/>
    </C:comp-filter>
  </C:filter>
</C:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	el := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/busy.ics").
		assertPropStatus(t, calQN("calendar-data"), http.StatusOK)
	value, err := scalarText(el)
	if err != nil {
		t.Fatal(err)
	}

	properties := icalendarPropertiesIn(t, value, "VCALENDAR", "VFREEBUSY")
	want := []string{"20240601T090000Z/20240601T100000Z"}
	if !slices.Equal(properties["FREEBUSY"], want) {
		t.Errorf("FREEBUSY periods = %v, want %v; value:\n%s", properties["FREEBUSY"], want, value)
	}
	// §9.6.7 narrows the periods; it does not touch the rest of the component.
	if got := properties["DTEND"]; len(got) != 1 || got[0] != "20240605T000000Z" {
		t.Errorf("DTEND = %v, want the stored bound; value:\n%s", got, value)
	}
}

// RFC 4791 §7.3 orders the zone a report resolves a floating value against: the
// CALDAV:timezone the request carries, else the CALDAV:calendar-timezone of the
// targeted collection, else UTC. §9.6.5 expansion is recurrence arithmetic over
// exactly those values, so the ordering has to reach the projection and not
// only the filter.
func TestRFC4791_ExpandResolvesFloatingValuesThroughTheReportTimezone(t *testing.T) {
	if _, err := time.LoadLocation("America/Chicago"); err != nil {
		t.Skip("tzdata unavailable")
	}

	// A floating DTSTART, so the zone decides which instant each instance names.
	const floatingRecurrence = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:floating\r\n" +
		"DTSTART:20240101T090000\r\nDTEND:20240101T100000\r\n" +
		"RRULE:FREQ=DAILY;COUNT=2\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"

	newServer := func(collectionTimezone *string) *DavServer {
		start := time.Date(2024, 1, 1, 9, 0, 0, 0, time.UTC)
		return &DavServer{store: &store.Store{
			Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{{
				Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", Timezone: collectionTimezone},
				Editor:   true,
			}}},
			Events: &fakeEventRepo{events: map[string]*store.Event{
				"1:floating": {CalendarID: 1, UID: "floating", RawICAL: floatingRecurrence, ETag: "e", DTStart: &start},
			}},
		}}
	}

	expandedStarts := func(t *testing.T, h *DavServer, body string) []string {
		t.Helper()
		req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		el := decodeMultistatus(t, rr).
			responseForHref(t, "/dav/calendars/1/floating.ics").
			assertPropStatus(t, calQN("calendar-data"), http.StatusOK)
		value, err := scalarText(el)
		if err != nil {
			t.Fatal(err)
		}
		return icalendarPropertiesIn(t, value, "VCALENDAR", "VEVENT")["DTSTART"]
	}

	queryBody := func(timezone string) string {
		return `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop><C:calendar-data><C:expand start="20240101T000000Z" end="20240101T120000Z"/></C:calendar-data></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter>` +
			timezone + `
</C:calendar-query>`
	}

	// The range ends at noon UTC. The first instance's 09:00 wall clock is
	// 09:00Z read as UTC, which is inside it, and 15:00Z read in Chicago, which
	// is not. So the zone in force decides whether anything comes back at all.
	t.Run("UTC when neither source names a zone", func(t *testing.T) {
		got := expandedStarts(t, newServer(nil), queryBody(""))
		if want := []string{"20240101T090000"}; !slices.Equal(got, want) {
			t.Errorf("expanded DTSTARTs = %v, want %v", got, want)
		}
	})

	t.Run("the request timezone is honoured", func(t *testing.T) {
		body := queryBody(`<C:timezone>` + grammarChicagoVTimezone() + `</C:timezone>`)
		if got := expandedStarts(t, newServer(nil), body); len(got) != 0 {
			t.Errorf("expanded DTSTARTs = %v, want none: 09:00 Chicago is outside the requested day", got)
		}
	})

	t.Run("the collection timezone answers when the request names none", func(t *testing.T) {
		chicago := chicagoVTimezoneObject()
		if got := expandedStarts(t, newServer(&chicago), queryBody("")); len(got) != 0 {
			t.Errorf("expanded DTSTARTs = %v, want none: the collection zone was not consulted", got)
		}
	})

	t.Run("the request timezone outranks the collection one", func(t *testing.T) {
		utc := vTimezoneObject("UTC")
		body := queryBody(`<C:timezone>` + grammarChicagoVTimezone() + `</C:timezone>`)
		if got := expandedStarts(t, newServer(&utc), body); len(got) != 0 {
			t.Errorf("expanded DTSTARTs = %v, want none: the collection zone outranked the request", got)
		}
	})
}
