package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC4791_Precondition_MinDateTime_RejectEarlierDates(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	propBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:min-date-time/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	minTime := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropDateTime(t, calQN("min-date-time"))

	testStart := minTime.AddDate(0, 0, -1)
	testEnd := testStart.Add(time.Hour)
	icalData := buildCalendarObject(buildVEvent("too-early",
		"DTSTART:"+testStart.Format("20060102T150405Z"),
		"DTEND:"+testEnd.Format("20060102T150405Z")))

	req = newCalendarPutRequest("/dav/calendars/1/too-early.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("min-date-time"))
}

// newYorkVTimezone backs the TZID fixtures below. RFC 4791 §4.1 requires a
// calendar object resource to carry one VTIMEZONE for every unique TZID it
// names, so a fixture referencing America/New_York without this is not a valid
// calendar object resource and cannot stand as an RFC 4791 test.
const newYorkVTimezone = "BEGIN:VTIMEZONE\r\n" +
	"TZID:America/New_York\r\n" +
	"BEGIN:DAYLIGHT\r\n" +
	"DTSTART:19700308T020000\r\n" +
	"RRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=2SU\r\n" +
	"TZOFFSETFROM:-0500\r\n" +
	"TZOFFSETTO:-0400\r\n" +
	"TZNAME:EDT\r\n" +
	"END:DAYLIGHT\r\n" +
	"BEGIN:STANDARD\r\n" +
	"DTSTART:19701101T020000\r\n" +
	"RRULE:FREQ=YEARLY;BYMONTH=11;BYDAY=1SU\r\n" +
	"TZOFFSETFROM:-0400\r\n" +
	"TZOFFSETTO:-0500\r\n" +
	"TZNAME:EST\r\n" +
	"END:STANDARD\r\n" +
	"END:VTIMEZONE\r\n"

// tzidEventFixture builds a one-VEVENT calendar object whose DTSTART and DTEND
// are RFC 5545 §3.3.5 form 3 values — date with local time and a time zone
// reference. That and UTC are the only forms a DATE-TIME may take; iCalendar
// has no numeric UTC-offset form.
func tzidEventFixture(uid string, start, end time.Time) string {
	return buildCalendarObject(newYorkVTimezone, buildVEvent(uid,
		"DTSTART;TZID=America/New_York:"+start.Format("20060102T150405"),
		"DTEND;TZID=America/New_York:"+end.Format("20060102T150405")))
}

func TestRFC4791_Precondition_MinDateTime_RejectEarlierDatesWithTZID(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("timezone data not available: %v", err)
	}

	propBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:min-date-time/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	minTime := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropDateTime(t, calQN("min-date-time"))

	testStart := minTime.AddDate(0, 0, -1).In(loc)
	testEnd := testStart.Add(time.Hour)
	icalData := tzidEventFixture("too-early-tzid", testStart, testEnd)

	req = newCalendarPutRequest("/dav/calendars/1/too-early-tzid.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("min-date-time"))
}

func TestRFC4791_Precondition_MaxDateTime_RejectLaterDates(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	propBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:max-date-time/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	maxTime := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropDateTime(t, calQN("max-date-time"))

	testStart := maxTime.AddDate(0, 0, 1)
	testEnd := testStart.Add(time.Hour)
	icalData := buildCalendarObject(buildVEvent("too-late",
		"DTSTART:"+testStart.Format("20060102T150405Z"),
		"DTEND:"+testEnd.Format("20060102T150405Z")))

	req = newCalendarPutRequest("/dav/calendars/1/too-late.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-date-time"))
}

// The max-date-time counterpart of the min-date-time TZID case above: the
// limit is compared against the instant a form-3 DATE-TIME denotes.
func TestRFC4791_Precondition_MaxDateTime_RejectLaterDatesWithTZID(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("timezone data not available: %v", err)
	}

	propBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:max-date-time/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	maxTime := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropDateTime(t, calQN("max-date-time"))

	testStart := maxTime.AddDate(0, 0, 1).In(loc)
	testEnd := testStart.Add(time.Hour)
	icalData := tzidEventFixture("too-late-tzid", testStart, testEnd)

	req = newCalendarPutRequest("/dav/calendars/1/too-late-tzid.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-date-time"))
}

// Sections 5.2.6, 5.2.7 and 5.3.2.1: the limit boundaries themselves.
//
// RFC 4791 states the max-date-time boundary twice and does not agree with
// itself. §5.2.7 calls the value "the inclusive latest date" and requires an
// error only for a value "later than this value"; the §5.3.2.1 precondition
// requires every stored DATE or DATE-TIME to be "less than" it, which rejects
// equality. CalCard resolves this in favour of §5.2.7, the property definition,
// which also makes the two limits symmetric: §5.2.6 ("earlier than") and
// §5.3.2.1 ("greater than or equal to") agree that min-date-time is inclusive.
//
// Both boundaries are pinned here so that choice cannot drift unnoticed. The
// one-unit-outside cases are what the neighbouring RejectLaterDates and
// PutBeforeMinDateTimeRejected tests cover; these are the equality cases they
// do not reach.
func TestRFC4791_Precondition_DateLimitsAreInclusive(t *testing.T) {
	h, _ := writableCalendarServer()
	req := newCalendarPropfind(t, &store.User{ID: 1}, "/dav/calendars/1/", "cal:min-date-time", "cal:max-date-time")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	limits := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/")
	minTime := limits.assertPropDateTime(t, calQN("min-date-time"))
	maxTime := limits.assertPropDateTime(t, calQN("max-date-time"))

	const icalUTC = "20060102T150405Z"
	tests := []struct {
		name      string
		uid       string
		dtStart   time.Time
		dtEnd     time.Time
		condition string // empty means the PUT must be accepted
	}{
		{
			name:    "DTEND exactly at max-date-time",
			uid:     "at-max",
			dtStart: maxTime.Add(-time.Hour),
			dtEnd:   maxTime,
		},
		{
			name:      "DTEND one second past max-date-time",
			uid:       "past-max",
			dtStart:   maxTime.Add(-time.Hour),
			dtEnd:     maxTime.Add(time.Second),
			condition: "max-date-time",
		},
		{
			name:    "DTSTART exactly at min-date-time",
			uid:     "at-min",
			dtStart: minTime,
			dtEnd:   minTime.Add(time.Hour),
		},
		{
			name:      "DTSTART one second before min-date-time",
			uid:       "before-min",
			dtStart:   minTime.Add(-time.Second),
			dtEnd:     minTime.Add(time.Hour),
			condition: "min-date-time",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, _ := writableCalendarServer()
			rr := putCalendarObject(t, h, tt.uid+".ics", buildCalendarObject(buildVEvent(tt.uid,
				"DTSTART:"+tt.dtStart.UTC().Format(icalUTC),
				"DTEND:"+tt.dtEnd.UTC().Format(icalUTC))))

			if tt.condition != "" {
				assertErrorConditions(t, rr, http.StatusForbidden, calQN(tt.condition))
				return
			}
			if rr.Code != http.StatusCreated {
				t.Fatalf("PUT with a value exactly on the limit = %d, want 201 Created (RFC 4791 §5.2.6/§5.2.7 make both limits inclusive); body: %s",
					rr.Code, rr.Body.String())
			}
		})
	}
}

// Section 5.2.6: min-date-time Precondition
func TestRFC4791_PutBeforeMinDateTimeRejected(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("too-old",
		"DTSTART:18000101T000000Z", "DTEND:18000101T010000Z"))
	req := newCalendarPutRequest("/dav/calendars/1/too-old.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("min-date-time"))
}

// Section 5.2.7: max-date-time Precondition
func TestRFC4791_PutAfterMaxDateTimeRejected(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("too-far",
		"DTSTART:22000101T000000Z", "DTEND:22000101T010000Z"))
	req := newCalendarPutRequest("/dav/calendars/1/too-far.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-date-time"))
}

// Sections 5.2.6, 5.2.7 and 5.3.2.1 bound "any DATE or DATE-TIME value" a
// calendar object resource stores, not merely its DTSTART and DTEND. Every
// date-valued property below is read and bounded, in both the single-value and
// the comma-separated list forms, and in the PERIOD form VFREEBUSY uses.
func TestRFC4791_Precondition_DateLimits_CoverEveryDateProperty(t *testing.T) {
	tests := []struct {
		name      string
		condition string
		ical      string
	}{
		{
			name:      "VTODO DUE beyond max-date-time",
			condition: "max-date-time",
			ical: buildCalendarObject(buildVTodo("late-due",
				"DTSTART:20240601T000000Z", "DUE:99991231T235959Z")),
		},
		{
			name:      "RECURRENCE-ID before min-date-time",
			condition: "min-date-time",
			ical: buildCalendarObject(buildVEvent("early-recurrence-id",
				"RECURRENCE-ID:15000101T000000Z", "DTSTART:20240601T100000Z", "DTEND:20240601T110000Z")),
		},
		{
			name:      "RDATE beyond max-date-time",
			condition: "max-date-time",
			ical: buildCalendarObject(buildVEvent("late-rdate",
				"DTSTART:20240601T100000Z", "DTEND:20240601T110000Z", "RDATE:99991231T235959Z")),
		},
		{
			name:      "RDATE list with one out-of-range member",
			condition: "max-date-time",
			ical: buildCalendarObject(buildVEvent("late-rdate-list",
				"DTSTART:20240601T100000Z", "DTEND:20240601T110000Z",
				"RDATE:20240602T100000Z,99991231T235959Z")),
		},
		{
			name:      "RDATE PERIOD start before min-date-time",
			condition: "min-date-time",
			ical: buildCalendarObject(buildVEvent("early-rdate-period",
				"RDATE;VALUE=PERIOD:18991231T235959Z/PT1H")),
		},
		{
			name:      "RDATE PERIOD end beyond max-date-time",
			condition: "max-date-time",
			ical: buildCalendarObject(buildVEvent("late-rdate-period",
				"RDATE;VALUE=PERIOD:21001231T230000Z/21010101T010000Z")),
		},
		{
			name:      "RRULE UNTIL before min-date-time",
			condition: "min-date-time",
			ical: buildCalendarObject(buildVEvent("early-until",
				"RRULE:FREQ=YEARLY;UNTIL=18990101T000000Z")),
		},
		{
			name:      "RRULE UNTIL beyond max-date-time",
			condition: "max-date-time",
			ical: buildCalendarObject(buildVEvent("late-until",
				"RRULE:FREQ=YEARLY;UNTIL=22000101T000000Z")),
		},
		{
			name:      "EXDATE before min-date-time",
			condition: "min-date-time",
			ical: buildCalendarObject(buildVEvent("early-exdate",
				"DTSTART:20240601T100000Z", "DTEND:20240601T110000Z",
				"RRULE:FREQ=DAILY;COUNT=3", "EXDATE:15000101T000000Z")),
		},
		{
			name:      "VJOURNAL DTSTAMP beyond max-date-time",
			condition: "max-date-time",
			ical: buildCalendarObject(buildVJournal("late-dtstamp",
				"DTSTAMP:99991231T235959Z", "DTSTART;VALUE=DATE:20240601")),
		},
		{
			name:      "VTODO COMPLETED before min-date-time",
			condition: "min-date-time",
			ical: buildCalendarObject(buildVTodo("early-completed",
				"DTSTART:20240601T000000Z", "COMPLETED:15000101T000000Z")),
		},
		{
			name:      "CREATED before min-date-time",
			condition: "min-date-time",
			ical: buildCalendarObject(buildVEvent("early-created",
				"DTSTART:20240601T100000Z", "CREATED:15000101T000000Z")),
		},
		{
			name:      "LAST-MODIFIED beyond max-date-time",
			condition: "max-date-time",
			ical: buildCalendarObject(buildVEvent("late-last-modified",
				"DTSTART:20240601T100000Z", "LAST-MODIFIED:99991231T235959Z")),
		},
		{
			name:      "absolute VALARM TRIGGER beyond max-date-time",
			condition: "max-date-time",
			ical: buildCalendarObject(buildVEvent("late-trigger",
				"DTSTART:20240601T100000Z",
				buildComponent("VALARM",
					"ACTION:DISPLAY", "DESCRIPTION:Alarm",
					"TRIGGER;VALUE=DATE-TIME:99991231T235959Z"))),
		},
		{
			name:      "VFREEBUSY period beyond max-date-time",
			condition: "max-date-time",
			ical: buildCalendarObject(buildVFreeBusy("late-freebusy",
				"FREEBUSY:20240601T100000Z/99991231T235959Z")),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, eventRepo := writableCalendarServer()

			rr := putCalendarObject(t, h, "limits.ics", tt.ical)

			assertErrorConditions(t, rr, http.StatusForbidden, calQN(tt.condition))
			if len(eventRepo.events) != 0 {
				t.Fatalf("rejected object was stored: %#v", eventRepo.events)
			}
		})
	}
}

func TestRFC4791_Precondition_RecurrenceUntilDateLimitsAreInclusive(t *testing.T) {
	tests := map[string]string{
		"minimum": ical.MinDateTime,
		"maximum": ical.MaxDateTime,
	}

	for name, boundary := range tests {
		t.Run(name, func(t *testing.T) {
			h, eventRepo := writableCalendarServer()
			body := buildCalendarObject(buildVEvent("until-"+name,
				"DTSTART:"+boundary,
				"RRULE:FREQ=YEARLY;UNTIL="+boundary))

			rr := putCalendarObject(t, h, "until-"+name+".ics", body)

			if rr.Code != http.StatusCreated {
				t.Fatalf("PUT with RRULE UNTIL on the %s date limit = %d, want 201: %s", name, rr.Code, rr.Body.String())
			}
			if len(eventRepo.events) != 1 {
				t.Fatalf("stored events = %d, want 1", len(eventRepo.events))
			}
		})
	}
}

// Sections 5.2.6 and 5.2.7 bound the DATE and DATE-TIME values a resource
// carries, not the instances a recurrence rule generates from them. This rule
// has only two instances, so it stays within max-instances while its generated
// second instance falls beyond max-date-time.
func TestRFC4791_Precondition_DateLimitsIgnoreGeneratedRecurrenceInstances(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("past-limit",
		"DTSTART:21001231T230000Z", "DTEND:21001231T235959Z", "RRULE:FREQ=YEARLY;COUNT=2"))
	req := newCalendarPutRequest("/dav/calendars/1/past-limit.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT with only a generated instance beyond max-date-time = %d, want 201: %s", rr.Code, rr.Body.String())
	}
}

// A DATE-form DTSTART is checked, because analyzeICalendar parses the DATE and
// DATE-TIME spellings through the same helper. §5.3.2.1 names both forms, and
// this is the half of that rule CalCard does enforce.
func TestRFC4791_Precondition_MinDateTime_RejectsDateFormValue(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{events: make(map[string]*store.Event)}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("early-date",
		"DTSTART;VALUE=DATE:18000101", "DTEND;VALUE=DATE:18000102"))
	req := newCalendarPutRequest("/dav/calendars/1/early-date.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("min-date-time"))
}
