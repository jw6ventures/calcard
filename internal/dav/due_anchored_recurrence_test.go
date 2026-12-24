package dav

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/ical"
)

const dueSeriesHref = "/dav/calendars/1/due-series.ics"

// expandedTodoDates expands raw over [from, until) and returns the
// "RECURRENCE-ID DUE" content lines of each VTODO returned, in order.
func expandedTodoDates(t *testing.T, raw, from, until string) []string {
	t.Helper()
	got, err := filterICalendarData(raw, newCalendarDataProjection(
		&calendarDataEl{Expand: expandRange(t, from, until)}, floatingZone{}))
	if err != nil {
		t.Fatalf("filterICalendarData() err = %v", err)
	}
	root, err := parseStoredICalendarObject(got)
	if err != nil {
		t.Fatalf("expanded output does not parse: %v\n%s", err, got)
	}
	var dates []string
	for _, todo := range root.children {
		if todo.count("RRULE")+todo.count("RDATE")+todo.count("EXDATE") != 0 {
			t.Errorf("expanded output kept a recurrence property:\n%s", got)
		}
		id, _ := todo.first("RECURRENCE-ID")
		due, _ := todo.first("DUE")
		dates = append(dates, id.keyPart+":"+id.value+" "+due.keyPart+":"+due.value)
	}
	return dates
}

// putDueSeries stores one object built from components and returns the server
// holding it, with the object stored.
func putDueSeries(t *testing.T, components ...string) (*DavServer, string) {
	t.Helper()
	body := buildCalendarObject(components...)
	h, _ := writableCalendarServer()
	mustPutCalendarObject(t, h, "due-series.ics", body)
	return h, body
}

func assertDueSeriesMatches(t *testing.T, h *DavServer, filter string, want bool) {
	t.Helper()
	if got := slices.Contains(calendarQueryMatches(t, h, filter), dueSeriesHref); got != want {
		t.Errorf("matched = %v, want %v for %s", got, want, filter)
	}
}

// A task's DUE anchors its recurrence set in whatever form it is written, and
// the RECURRENCE-ID of each instance follows that form.
func TestDueAnchoredSeriesExpandsInTheFormOfItsDue(t *testing.T) {
	zone := buildComponent("VTIMEZONE", "TZID:Test/Eastern",
		buildComponent("STANDARD", "DTSTART:20071104T020000", "RRULE:FREQ=YEARLY;BYMONTH=11;BYDAY=1SU",
			"TZOFFSETFROM:-0400", "TZOFFSETTO:-0500"),
		buildComponent("DAYLIGHT", "DTSTART:20070311T020000", "RRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=2SU",
			"TZOFFSETFROM:-0500", "TZOFFSETTO:-0400"))
	tests := map[string]struct {
		components  []string
		from, until string
		want        []string
	}{
		"date": {
			[]string{buildVTodo("due-series", "DUE;VALUE=DATE:20260601", "RRULE:FREQ=DAILY;COUNT=60")},
			"20260602T000000Z", "20260604T000000Z",
			// §9.9 places a DUE alone in the range ending at it, not the one it starts.
			[]string{
				"RECURRENCE-ID;VALUE=DATE:20260603 DUE;VALUE=DATE:20260603",
				"RECURRENCE-ID;VALUE=DATE:20260604 DUE;VALUE=DATE:20260604",
			},
		},
		"floating": {
			[]string{buildVTodo("due-series", "DUE:20260601T170000", "RRULE:FREQ=DAILY;COUNT=60")},
			"20260602T000000Z", "20260603T000000Z",
			[]string{"RECURRENCE-ID:20260602T170000 DUE:20260602T170000"},
		},
		"zoned across a transition": {
			[]string{zone, buildVTodo("due-series", "DUE;TZID=Test/Eastern:20261031T170000", "RRULE:FREQ=DAILY;COUNT=3")},
			"20261031T000000Z", "20261103T000000Z",
			[]string{
				"RECURRENCE-ID:20261031T210000Z DUE:20261031T210000Z",
				"RECURRENCE-ID:20261101T220000Z DUE:20261101T220000Z",
				"RECURRENCE-ID:20261102T220000Z DUE:20261102T220000Z",
			},
		},
		"exdate": {
			[]string{buildVTodo("due-series", "DUE:20260601T170000Z", "RRULE:FREQ=DAILY;COUNT=3", "EXDATE:20260602T170000Z")},
			"20260601T000000Z", "20260610T000000Z",
			[]string{
				"RECURRENCE-ID:20260601T170000Z DUE:20260601T170000Z",
				"RECURRENCE-ID:20260603T170000Z DUE:20260603T170000Z",
			},
		},
		"rdate alone": {
			[]string{buildVTodo("due-series", "DUE:20260601T170000Z", "RDATE:20260615T170000Z")},
			"20260601T000000Z", "20260630T000000Z",
			[]string{
				"RECURRENCE-ID:20260601T170000Z DUE:20260601T170000Z",
				"RECURRENCE-ID:20260615T170000Z DUE:20260615T170000Z",
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, body := putDueSeries(t, tt.components...)
			if got := expandedTodoDates(t, body, tt.from, tt.until); !slices.Equal(got, tt.want) {
				t.Errorf("expanded to\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tt.want, "\n"))
			}
		})
	}
}

// An override names a slot of a DUE-anchored series by the DUE the slot would
// have had, and replaces that instance alone.
func TestDueAnchoredSeriesOverrideReplacesItsSlot(t *testing.T) {
	h, body := putDueSeries(t,
		buildVTodo("due-series", "DUE:20260601T170000Z", "RRULE:FREQ=DAILY;COUNT=5"),
		buildVTodo("due-series", "RECURRENCE-ID:20260602T170000Z", "DUE:20260620T090000Z"))

	assertDueSeriesMatches(t, h, todoTimeRangeFilter("20260602T000000Z", "20260603T000000Z"), false)
	assertDueSeriesMatches(t, h, todoTimeRangeFilter("20260603T000000Z", "20260604T000000Z"), true)
	assertDueSeriesMatches(t, h, todoTimeRangeFilter("20260620T000000Z", "20260621T000000Z"), true)

	want := []string{
		"RECURRENCE-ID:20260601T170000Z DUE:20260601T170000Z",
		"RECURRENCE-ID:20260603T170000Z DUE:20260603T170000Z",
		"RECURRENCE-ID:20260604T170000Z DUE:20260604T170000Z",
		"RECURRENCE-ID:20260605T170000Z DUE:20260605T170000Z",
		"RECURRENCE-ID:20260602T170000Z DUE:20260620T090000Z",
	}
	if got := expandedTodoDates(t, body, "20260601T000000Z", "20260701T000000Z"); !slices.Equal(got, want) {
		t.Errorf("expanded to\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// A RANGE=THISANDFUTURE override moves its slot and every later one by the
// distance between its own anchor and the slot it names, whether that anchor
// is a DUE or, once the client gives the task a start, a DTSTART.
func TestDueAnchoredSeriesThisAndFutureOverrideMovesLaterInstances(t *testing.T) {
	for name, dates := range map[string][]string{
		"due alone":     {"DUE:20260603T190000Z"},
		"start and due": {"DTSTART:20260603T180000Z", "DUE:20260603T190000Z"},
	} {
		t.Run(name, func(t *testing.T) {
			h, body := putDueSeries(t,
				buildVTodo("due-series", "DUE:20260601T170000Z", "RRULE:FREQ=DAILY;COUNT=4"),
				buildVTodo("due-series", append([]string{"RECURRENCE-ID;RANGE=THISANDFUTURE:20260603T170000Z"}, dates...)...))
			// The last instance is matched where the override moves it alone.
			assertDueSeriesMatches(t, h, todoTimeRangeFilter("20260604T163000Z", "20260604T173000Z"), false)
			assertDueSeriesMatches(t, h, todoTimeRangeFilter("20260604T183000Z", "20260604T193000Z"), true)
			want := []string{
				"RECURRENCE-ID:20260602T170000Z DUE:20260602T170000Z",
				"RECURRENCE-ID:20260603T170000Z DUE:20260603T190000Z",
				"RECURRENCE-ID:20260604T170000Z DUE:20260604T190000Z",
			}
			if got := expandedTodoDates(t, body, "20260602T000000Z", "20260701T000000Z"); !slices.Equal(got, want) {
				t.Errorf("expanded to\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

// An override writing a DUE alone is placed by it in a series with a DTSTART
// too, so each later instance falls due a day after the last.
func TestThisAndFutureOverrideWithADueAloneMovesWithItsSlots(t *testing.T) {
	_, body := putDueSeries(t,
		buildVTodo("due-series", "DTSTART:20260601T160000Z", "DUE:20260601T170000Z", "RRULE:FREQ=DAILY;COUNT=4"),
		buildVTodo("due-series", "RECURRENCE-ID;RANGE=THISANDFUTURE:20260603T160000Z", "DUE:20260603T190000Z"))
	want := []string{
		"RECURRENCE-ID:20260603T160000Z DUE:20260603T190000Z",
		"RECURRENCE-ID:20260604T160000Z DUE:20260604T190000Z",
	}
	if got := expandedTodoDates(t, body, "20260603T000000Z", "20260701T000000Z"); !slices.Equal(got, want) {
		t.Errorf("expanded to\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// A RECURRENCE-ID has the value type of the DUE anchoring the series, as it
// has that of a DTSTART.
func TestDueAnchoredSeriesRefusesARecurrenceIDOfAnotherType(t *testing.T) {
	h, _ := writableCalendarServer()
	body := buildCalendarObject(
		buildVTodo("due-series", "DUE:20260601T170000Z", "RRULE:FREQ=DAILY;COUNT=5"),
		buildVTodo("due-series", "RECURRENCE-ID;VALUE=DATE:20260602", "DUE;VALUE=DATE:20260603"))
	rr := putCalendarObject(t, h, "due-series.ics", body)
	if rr.Code != http.StatusForbidden {
		t.Errorf("PUT = %d, want 403; body: %s", rr.Code, rr.Body.String())
	}
}

// A RELATED=END alarm fires relative to each instance's DUE. RFC 5545
// §3.8.6.3 lets a trigger relate to the start only of a task with a DTSTART,
// so without one such an alarm never fires.
func TestDueAnchoredSeriesAlarmsFollowEachInstance(t *testing.T) {
	alarmFilter := func(start, end string) string {
		return `<C:comp-filter name="VCALENDAR"><C:comp-filter name="VTODO"><C:comp-filter name="VALARM">` +
			`<C:time-range start="` + start + `" end="` + end + `"/></C:comp-filter></C:comp-filter></C:comp-filter>`
	}
	tests := map[string]struct {
		trigger    string
		start, end string
		want       bool
	}{
		"end, first instance":    {"TRIGGER;RELATED=END:-PT1H", "20260601T155900Z", "20260601T160100Z", true},
		"end, later instance":    {"TRIGGER;RELATED=END:-PT1H", "20260615T155900Z", "20260615T160100Z", true},
		"end, at the due itself": {"TRIGGER;RELATED=END:-PT1H", "20260615T165900Z", "20260615T170100Z", false},
		"end, days before":       {"TRIGGER;RELATED=END:-P2D", "20260613T165900Z", "20260613T170100Z", true},
		"end, past the last":     {"TRIGGER;RELATED=END:-PT1H", "20260801T000000Z", "20260901T000000Z", false},
		"start":                  {"TRIGGER:-PT1H", "20260615T000000Z", "20260616T000000Z", false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, _ := putDueSeries(t, buildVTodo("due-series", "DUE:20260601T170000Z", "RRULE:FREQ=DAILY;COUNT=60",
				buildComponent("VALARM", "ACTION:DISPLAY", "DESCRIPTION:reminder", tt.trigger)))
			assertDueSeriesMatches(t, h, alarmFilter(tt.start, tt.end), tt.want)
		})
	}
}

// limit-recurrence-set keeps the overrides reaching the range alone.
func TestDueAnchoredSeriesLimitsItsOverridesToTheRange(t *testing.T) {
	raw := buildCalendarObject(
		buildVTodo("due-series", "DUE:20260601T170000Z", "RRULE:FREQ=DAILY;COUNT=60"),
		buildVTodo("due-series", "RECURRENCE-ID;RANGE=THISANDFUTURE:20260603T170000Z", "DUE:20260603T190000Z"),
		buildVTodo("due-series", "RECURRENCE-ID;RANGE=THISANDFUTURE:20260620T170000Z", "DUE:20260620T200000Z"))
	got, err := filterICalendarData(raw, newCalendarDataProjection(
		&calendarDataEl{LimitRecurrenceSet: expandRange(t, "20260610T000000Z", "20260611T000000Z")}, floatingZone{}))
	if err != nil {
		t.Fatalf("filterICalendarData() err = %v", err)
	}
	if !strings.Contains(got, "THISANDFUTURE:20260603T170000Z") || strings.Contains(got, "THISANDFUTURE:20260620T170000Z") {
		t.Errorf("limited set does not hold only the override governing the range:\n%s", got)
	}
}

// A DUE-anchored rule is held to CALDAV:max-instances as any other is.
func TestDueAnchoredSeriesIsHeldToMaxInstances(t *testing.T) {
	h, _ := writableCalendarServer()
	rr := putCalendarObject(t, h, "due-series.ics",
		buildCalendarObject(buildVTodo("due-series", "DUE:20260601T170000Z", "RRULE:FREQ=MINUTELY")))
	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "max-instances") {
		t.Errorf("PUT = %d, want 403 max-instances (limit %d); body: %s", rr.Code, ical.MaxRecurrenceInstances, rr.Body.String())
	}
}

// The VTIMEZONE the server writes for a zone the task names without defining
// covers the whole series, not the DUE alone: a yearly task due from 1990
// reaches past 2007, when US daylight time moved to begin in March.
func TestDueAnchoredSeriesGetsAZoneDefinitionCoveringItsInstances(t *testing.T) {
	requireHostZones(t, "America/New_York")
	h, repo := writableCalendarServer()
	mustPutCalendarObject(t, h, "due-series.ics", buildCalendarObject(
		buildVTodo("due-series", "DUE;TZID=America/New_York:19900320T170000", "RRULE:FREQ=YEARLY;COUNT=30")))
	stored := storedEventByUID(repo, "due-series")
	if stored == nil {
		t.Fatal("the task was not stored")
	}
	if !strings.Contains(stored.RawICAL, "DTSTART:20070311T020000") {
		t.Errorf("the stored definition lacks the daylight time starting 11 March 2007:\n%s", stored.RawICAL)
	}

	// Read through the stored definition alone, as a client reads it: 17:00
	// on 20 March is standard time until 2006 and daylight time from 2007.
	want := []string{
		"RECURRENCE-ID:20060320T220000Z DUE:20060320T220000Z",
		"RECURRENCE-ID:20070320T210000Z DUE:20070320T210000Z",
	}
	if got := expandedTodoDates(t, clientReading(stored.RawICAL), "20060101T000000Z", "20080101T000000Z"); !slices.Equal(got, want) {
		t.Errorf("expanded to\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
