package dav

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// Section 5.3.2.1: submitted data must be valid for its media type. Each case
// carries exactly one structural defect and is otherwise a well-formed
// iCalendar object, so the rejection can only be the defect it names.
func TestRFC4791_RejectMalformedICalendar(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	tests := []struct {
		name        string
		data        string
		description string
	}{
		{
			name:        "missing VCALENDAR wrapper",
			data:        buildVEvent("test"),
			description: "calendar data must be wrapped in VCALENDAR",
		},
		{
			name:        "unbalanced BEGIN/END",
			data:        "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:" + testProdID + "\r\nBEGIN:VEVENT\r\nUID:test\r\nEND:VCALENDAR\r\n",
			description: "BEGIN must match END tags",
		},
		{
			name:        "no calendar components",
			data:        buildCalendarObject(),
			description: "calendar must contain at least one component",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := newCalendarPutRequest("/dav/calendars/1/test.ics", strings.NewReader(tt.data))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Put(rr, req)

			// §1.3: resubmitting the same malformed body can only fail again,
			// which is the 403 half of the precondition status rule.
			assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-data"))
		})
	}
}

func TestRFC4791_PutContentTypeValidation(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	validIcal := buildCalendarObject(buildVEvent("test"))

	// §5.3.2.1 requires a supported calendar media type. Parameters do not
	// change the text/calendar media type.
	req := newCalendarPutRequest("/dav/calendars/1/test.ics", strings.NewReader(validIcal))
	req.Header.Set("Content-Type", "text/calendar; charset=utf-8")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("Valid calendar data with proper Content-Type should succeed, got %d", rr.Code)
	}
}

func TestRFC4791_Precondition_SupportedCalendarData_RejectUnsupportedMediaType(t *testing.T) {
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
    <cal:supported-calendar-data/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropStatus(t, calQN("supported-calendar-data"), http.StatusOK)

	icalData := buildCalendarObject(buildVEvent("unsupported"))
	req = newCalendarPutRequest("/dav/calendars/1/unsupported.ics", strings.NewReader(icalData))
	req.Header.Set("Content-Type", "application/octet-stream")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-data"))
}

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

	h.Propfind(rr, req)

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

	h.Put(rr, req)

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

	h.Propfind(rr, req)

	minTime := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropDateTime(t, calQN("min-date-time"))

	testStart := minTime.AddDate(0, 0, -1).In(loc)
	testEnd := testStart.Add(time.Hour)
	icalData := tzidEventFixture("too-early-tzid", testStart, testEnd)

	req = newCalendarPutRequest("/dav/calendars/1/too-early-tzid.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.Put(rr, req)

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

	h.Propfind(rr, req)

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

	h.Put(rr, req)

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

	h.Propfind(rr, req)

	maxTime := decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertPropDateTime(t, calQN("max-date-time"))

	testStart := maxTime.AddDate(0, 0, 1).In(loc)
	testEnd := testStart.Add(time.Hour)
	icalData := tzidEventFixture("too-late-tzid", testStart, testEnd)

	req = newCalendarPutRequest("/dav/calendars/1/too-late-tzid.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()

	h.Put(rr, req)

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
	now := store.Now()
	newServer := func() (*DavServer, *store.User) {
		calRepo := &fakeCalendarRepo{
			accessible: []store.CalendarAccess{
				{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: now}, Editor: true},
			},
		}
		return &DavServer{store: &store.Store{
			Calendars: calRepo,
			Events:    &fakeEventRepo{events: make(map[string]*store.Event)},
		}}, &store.User{ID: 1}
	}

	h, user := newServer()
	propBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <d:prop>
    <cal:min-date-time/>
    <cal:max-date-time/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", strings.NewReader(propBody))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Propfind(rr, req)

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
			h, user := newServer()
			icalData := buildCalendarObject(buildVEvent(tt.uid,
				"DTSTART:"+tt.dtStart.UTC().Format(icalUTC),
				"DTEND:"+tt.dtEnd.UTC().Format(icalUTC)))

			req := newCalendarPutRequest("/dav/calendars/1/"+tt.uid+".ics", strings.NewReader(icalData))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Put(rr, req)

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

	h.Put(rr, req)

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

	h.Put(rr, req)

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
			calRepo := &fakeCalendarRepo{
				accessible: []store.CalendarAccess{
					{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
				},
			}
			eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
			user := &store.User{ID: 1}

			req := newCalendarPutRequest("/dav/calendars/1/limits.ics", strings.NewReader(tt.ical))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Put(rr, req)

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

	h.Put(rr, req)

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

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("min-date-time"))
}

// Section 5.2.9: max-attendees-per-instance Precondition
func TestRFC4791_PutExceedsMaxAttendeesPerInstance(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	attendees := make([]string, 0, ical.MaxAttendeesPerInstance+2)
	attendees = append(attendees, "DTSTART:20240101T000000Z")
	alarmAttendees := []string{"ACTION:EMAIL", "TRIGGER:-PT15M", "DESCRIPTION:Alarm", "SUMMARY:Alarm"}
	for i := 0; i < ical.MaxAttendeesPerInstance+1; i++ {
		attendees = append(attendees, fmt.Sprintf("ATTENDEE:mailto:user%d@example.com", i))
		alarmAttendees = append(alarmAttendees, fmt.Sprintf("ATTENDEE:mailto:alarm%d@example.com", i))
	}
	tests := map[string]string{
		"VEVENT":              buildCalendarObject(buildVEvent("attendees", attendees...)),
		"VEVENT EMAIL VALARM": buildCalendarObject(buildVEvent("alarm-attendees", buildComponent("VALARM", alarmAttendees...))),
		"VFREEBUSY":           buildCalendarObject(buildVFreeBusy("freebusy-attendees", attendees...)),
	}
	for name, icalData := range tests {
		t.Run(name, func(t *testing.T) {
			req := newCalendarPutRequest("/dav/calendars/1/attendees.ics", strings.NewReader(icalData))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Put(rr, req)

			assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-attendees-per-instance"))
		})
	}
}

// Section 5.2.8: max-instances Precondition
func TestRFC4791_PutExceedsMaxInstances(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("too-many",
		"DTSTART:20240101T000000Z", "RRULE:FREQ=DAILY;COUNT=2001"))
	req := newCalendarPutRequest("/dav/calendars/1/too-many.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-instances"))
}

// A recurrence rule that terminates at neither COUNT nor UNTIL generates
// instances without end, and a sub-second frequency generates them faster than
// any range can absorb. RFC 4791 §5.2.8 bounds the stored resource by
// CALDAV:max-instances however the pattern spells itself, so the validator has
// to answer these rather than run them out.
// A rule with no COUNT or UNTIL is measured over one year, which leaves the
// sub-daily frequencies past CALDAV:max-instances while admitting the
// calendar-scale ones (see TestRFC4791_PutAcceptsUnboundedCalendarRecurrence).
func TestRFC4791_PutRejectsSubDailyAndOversizedRecurrence(t *testing.T) {
	for _, tt := range []struct {
		name  string
		rrule string
	}{
		{name: "unbounded secondly", rrule: "RRULE:FREQ=SECONDLY"},
		{name: "unbounded secondly with interval", rrule: "RRULE:FREQ=SECONDLY;INTERVAL=1"},
		{name: "unbounded minutely", rrule: "RRULE:FREQ=MINUTELY"},
		{name: "unbounded hourly", rrule: "RRULE:FREQ=HOURLY"},
		{name: "secondly past the limit", rrule: "RRULE:FREQ=SECONDLY;COUNT=100000"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{
				accessible: []store.CalendarAccess{
					{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
				},
			}
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}

			icalData := buildCalendarObject(buildVEvent("unbounded",
				"DTSTART:20240101T000000Z", tt.rrule))
			req := newCalendarPutRequest("/dav/calendars/1/unbounded.ics", strings.NewReader(icalData))
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.Put(rr, req)

			assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-instances"))
		})
	}
}

func TestRFC4791_PutExceedsMaxInstancesLowercaseParams(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("too-many-lower",
		"DTSTART:20240101T000000Z", "RRULE:freq=daily;count=2001"))
	req := newCalendarPutRequest("/dav/calendars/1/too-many-lower.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-instances"))
}

func TestRFC4791_PutExceedsMaxInstancesWithoutCount(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	user := &store.User{ID: 1}

	tests := map[string]string{
		"UNTIL beyond limit": buildCalendarObject(buildVEvent("until",
			"DTSTART:20240101T000000Z", "RRULE:FREQ=DAILY;UNTIL=20270101T000000Z")),
		"COUNT beyond limit": buildCalendarObject(buildVEvent("count",
			"DTSTART:20240101T000000Z", "RRULE:FREQ=DAILY;COUNT=1500")),
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
			req := newCalendarPutRequest("/dav/calendars/1/instances.ics", strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Put(rr, req)

			assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-instances"))
		})
	}
}

func TestRFC4791_PutExceedsMaxInstancesWithRDates(t *testing.T) {
	calRepo := &fakeCalendarRepo{accessible: []store.CalendarAccess{{
		Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true,
	}}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	rdates := make([]string, 0, ical.MaxRecurrenceInstances)
	for i := 1; i <= ical.MaxRecurrenceInstances; i++ {
		rdates = append(rdates, start.AddDate(0, 0, i).Format("20060102T150405Z"))
	}
	body := buildCalendarObject(buildVEvent("rdates",
		"DTSTART:"+start.Format("20060102T150405Z"), "RDATE:"+strings.Join(rdates, ",")))
	req := newCalendarPutRequest("/dav/calendars/1/rdates.ics", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-instances"))
}

// Section 5.3.2.1: CALDAV:supported-calendar-data Precondition
func TestRFC4791_PutWithUnsupportedMediaType(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	// Try to PUT with unsupported content type (e.g., JSON instead of iCalendar)
	jsonData := `{"summary": "Test Event"}`
	req := newCalendarPutRequest("/dav/calendars/1/test.ics", strings.NewReader(jsonData))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-data"))
}

// Section 5.3.2.1: Content-Type is required for calendar object resources
func TestRFC4791_PutWithoutContentTypeRejected(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("no-ctype", "SUMMARY:No Content-Type"))
	req := httptest.NewRequest(http.MethodPut, "/dav/calendars/1/no-ctype.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-data"))
}

// Section 5.3.2.1: text/plain is not supported calendar data
func TestRFC4791_PutWithTextPlainRejected(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("plain-text", "SUMMARY:Plain Text"))
	req := newCalendarPutRequest("/dav/calendars/1/plain-text.ics", strings.NewReader(icalData))
	req.Header.Set("Content-Type", "text/plain")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-data"))
}

// Section 5.3.2.1 (CALDAV:supported-calendar-data) and §5.2.4: PUT admits
// exactly the media type CALDAV:supported-calendar-data advertises. Matching the
// header by prefix instead of parsing it lets through types the collection never
// claimed to hold, including a version of iCalendar the server does not parse.
func TestRFC4791_PutMediaTypeMatchesTheAdvertisedCalendarData(t *testing.T) {
	accepted := map[string]string{
		"the advertised type":         "text/calendar",
		"with a charset parameter":    "text/calendar; charset=utf-8",
		"with the advertised version": "text/calendar; version=2.0",
		"case-insensitive type":       "TEXT/Calendar",
		"parameters in either order":  "text/calendar; version=2.0; charset=utf-8",
	}
	refused := map[string]string{
		"an unadvertised version":          "text/calendar; version=1.0",
		"a longer type sharing the prefix": "text/calendarjunk",
		"an unregistered iCalendar type":   "application/ical",
		"the .ics extension as a type":     "application/ics",
		"vCard data":                       "text/vcard",
		"JSON":                             "application/json",
		"an unparseable header":            "text/calendar;;",
	}

	newServer := func() *DavServer {
		return &DavServer{store: &store.Store{
			Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{
				{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
			}},
			Events: &fakeEventRepo{events: map[string]*store.Event{}},
		}}
	}
	user := &store.User{ID: 1}
	icalData := buildCalendarObject(buildVEvent("media-type", "SUMMARY:Media Type"))

	for name, contentType := range accepted {
		t.Run("accepted/"+name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/dav/calendars/1/media-type.ics", strings.NewReader(icalData))
			req.Header.Set("Content-Type", contentType)
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			newServer().Put(rr, req)

			if rr.Code != http.StatusCreated {
				t.Errorf("PUT with Content-Type %q = %d, want 201; body: %s", contentType, rr.Code, rr.Body.String())
			}
		})
	}

	for name, contentType := range refused {
		t.Run("refused/"+name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/dav/calendars/1/media-type.ics", strings.NewReader(icalData))
			req.Header.Set("Content-Type", contentType)
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			newServer().Put(rr, req)

			assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-data"))
		})
	}
}

// Section 5.3.2.1: CALDAV:supported-calendar-component Precondition
func TestRFC4791_PutWithUnsupportedComponent(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	// Try to PUT a mix of supported and unsupported components.
	unsupportedData := buildCalendarObject(
		buildVEvent("event1", "SUMMARY:Test"),
		buildComponent("VAVAILABILITY", "UID:avail1", "DTSTAMP:"+testDTStamp,
			"DTSTART:20240101T000000Z", "DTEND:20240101T235959Z"))
	req := newCalendarPutRequest("/dav/calendars/1/unsupported.ics", strings.NewReader(unsupportedData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-component"))
}

// Section 5.3.2.1: CALDAV:max-resource-size Precondition
func TestRFC4791_PutExceedsMaxResourceSize(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	// Create a very large iCalendar object
	largeDescription := strings.Repeat("A", 1024*1024*15) // 15MB
	largeIcal := buildCalendarObject(buildVEvent("large", "DESCRIPTION:"+largeDescription))

	req := newCalendarPutRequest("/dav/calendars/1/large.ics", strings.NewReader(largeIcal))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("max-resource-size"))
}

// Sections 4.1 and 5.3.2.1: METHOD is forbidden in calendar object resources.
func TestRFC4791_ValidCalendarObject_RejectMethodProperty(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject("METHOD:REQUEST\r\n",
		buildVEvent("method-reject", "SUMMARY:Method"))
	req := newCalendarPutRequest("/dav/calendars/1/method.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-object-resource"))
}

// Section 4.1: a calendar object resource MUST NOT contain more than one type of
// calendar component, VTIMEZONE excepted. The differing-UID rule from the same
// section is covered by TestRFC4791_PutWithDifferentUIDsRejected.
func TestRFC4791_ValidCalendarObject_RejectMixedComponentTypes(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("same"), buildVTodo("same"))
	req := newCalendarPutRequest("/dav/calendars/1/mixed.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-object-resource"))
}

func TestRFC4791_ValidCalendarObject_RejectMissingUID(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	// Valid but for the missing UID, so the rejection can only be that.
	icalData := buildCalendarObject(buildComponent("VEVENT",
		"DTSTAMP:"+testDTStamp, "DTSTART:"+testDTStart, "SUMMARY:Missing UID"))
	req := newCalendarPutRequest("/dav/calendars/1/missing-uid.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-object-resource"))
}

// Section 4.1: a UID is unique within a calendar collection, so a second
// resource name carrying one already in use fails CALDAV:no-uid-conflict, whose
// DAV:href reports the resource that already holds it (§5.3.2.1).
//
// This is the sequential case. The concurrent one is settled inside
// Store.PutCalendarObject, whose transaction resolves the UID owner and writes
// under the same advisory locks; TestPostgres_ConcurrentPutsOneUIDTwoResources
// exercises it against a live database.
func TestRFC4791_UIDUniqueness_SameUIDMustBeSameResource(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("dup-uid", "SUMMARY:First"))
	req := newCalendarPutRequest("/dav/calendars/1/first.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Put(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("initial PUT to an unmapped resource name = %d, want 201 Created", rr.Code)
	}

	icalData = buildCalendarObject(buildVEvent("dup-uid", "SUMMARY:Second"))
	req = newCalendarPutRequest("/dav/calendars/1/second.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()
	h.Put(rr, req)

	assertUIDConflict(t, rr, "/dav/calendars/1/first.ics")
}

// Section 5.3.2.1: an overwrite may not replace a resource with one carrying a
// different UID. The DAV:href names the resource whose UID the request would
// have changed, which is the request target itself.
func TestRFC4791_UpdateDoesNotAllowChangingUID(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{events: make(map[string]*store.Event)}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("uid-one", "SUMMARY:Original"))
	req := newCalendarPutRequest("/dav/calendars/1/same.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Put(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("initial PUT to an unmapped resource name = %d, want 201 Created", rr.Code)
	}

	icalData = buildCalendarObject(buildVEvent("uid-two", "SUMMARY:Changed"))
	req = newCalendarPutRequest("/dav/calendars/1/same.ics", strings.NewReader(icalData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()
	h.Put(rr, req)

	assertUIDConflict(t, rr, "/dav/calendars/1/same.ics")
}

// Section 5.3.2.1: Multiple different UIDs in a single resource must be rejected
func TestRFC4791_PutWithDifferentUIDsRejected(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	// RFC 4791 Section 4.1: Calendar object resource MUST NOT mix different UIDs in one resource
	multiEventData := buildCalendarObject(buildVEvent("event1"), buildVEvent("event2"))
	req := newCalendarPutRequest("/dav/calendars/1/multi.ics", strings.NewReader(multiEventData))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-calendar-object-resource"))
}

// Section 5.3.2.1: Calendar object resources MUST NOT be created directly in calendar-home
func TestRFC4791_PutCalendarObjectAtCalendarHomeRejected(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	icalData := buildCalendarObject(buildVEvent("home-root", "SUMMARY:Home Root"))
	req := newCalendarPutRequest("/dav/calendars/event.ics", strings.NewReader(icalData))
	req.Header.Set("Content-Type", "text/calendar")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	if rr.Code != http.StatusForbidden {
		t.Errorf("PUT of a calendar object directly into the calendar home = %d, want 403 Forbidden", rr.Code)
	}
}

// Sections 5.2.3 and 5.3.2.1: a collection that restricts itself to one
// component type advertises that set and refuses every other type with
// CALDAV:supported-calendar-component, for the per-collection set MKCALENDAR
// establishes.
func TestRFC4791_CollectionComponentSetIsEnforcedOnPut(t *testing.T) {
	h, _, user := calendarPropertyServer(store.Calendar{SupportedComponents: []string{"VTODO"}})

	rr := httptest.NewRecorder()
	h.Propfind(rr, newCalendarPropfind(t, user, "/dav/calendars/1/", "cal:supported-calendar-component-set"))
	decodeMultistatus(t, rr).
		responseForHref(t, "/dav/calendars/1/").
		assertSupportedComponents(t, "VTODO")

	req := newCalendarPutRequest("/dav/calendars/1/task.ics", strings.NewReader(buildCalendarObject(buildVTodo("restricted-todo"))))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()
	h.Put(rr, req)
	if rr.Code != http.StatusCreated {
		t.Errorf("PUT of an advertised component type = %d, want 201; body: %s", rr.Code, rr.Body.String())
	}

	req = newCalendarPutRequest("/dav/calendars/1/meeting.ics", strings.NewReader(buildCalendarObject(buildVEvent("restricted-event"))))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr = httptest.NewRecorder()
	h.Put(rr, req)
	assertErrorConditions(t, rr, http.StatusForbidden, calQN("supported-calendar-component"))
}
