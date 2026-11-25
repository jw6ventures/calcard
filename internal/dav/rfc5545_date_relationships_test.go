package dav

import (
	"slices"
	"strings"
	"testing"
)

// RFC 5545 §3.8.2.2 and §3.8.2.3: DTEND and DUE are a date with local time if
// and only if DTSTART is, since a floating end read against a fixed start
// gives the component a different length for every reader's time zone.
func TestPutRefusesAnEndWhoseLocalTimeDiffersFromItsStart(t *testing.T) {
	assertPutRefusedAsInvalidData(t, map[string]string{
		"floating DTSTART, UTC DTEND": buildCalendarObject(buildVEvent("mixed-end",
			"DTSTART:20260105T090000", "DTEND:20260105T100000Z")),
		"floating DTSTART, zoned DTEND": buildCalendarObject(buildVEvent("mixed-end",
			"DTSTART:20260105T090000", "DTEND;TZID=Europe/Berlin:20260105T100000")),
		"UTC DTSTART, floating DTEND": buildCalendarObject(buildVEvent("mixed-end",
			"DTSTART:20260105T090000Z", "DTEND:20260105T100000")),
		"floating DTSTART, UTC DUE": buildCalendarObject(buildVTodo("mixed-due",
			"DTSTART:20260105T090000", "DUE:20260105T100000Z")),
		"zoned DTSTART, floating DUE": buildCalendarObject(buildVTodo("mixed-due",
			"DTSTART;TZID=Europe/Berlin:20260105T090000", "DUE:20260105T100000")),
	})
}

// A zoned start and a UTC end both name fixed instants, which §3.8.2.2 admits.
func TestPutAcceptsAZonedStartWithAUTCEnd(t *testing.T) {
	h, _ := writableCalendarServer()
	mustPutCalendarObject(t, h, "fixed.ics", buildCalendarObject(buildVEvent("fixed",
		"DTSTART;TZID=Europe/Berlin:20260105T090000", "DTEND:20260105T090000Z")))
}

// RFC 5545 §3.8.4.4 holds a RECURRENCE-ID to the value type of its series'
// DTSTART and to being a date with local time exactly when DTSTART is; it
// does not require the same zone. An override naming its instance in UTC or
// in another zone is the one Exchange and Outlook write, and it replaces the
// instance it names.
func TestOverrideMayNameItsInstanceInAnotherZone(t *testing.T) {
	master := buildVEvent("zoned-series", "DTSTART;TZID=Europe/Berlin:20260105T090000",
		"DURATION:PT1H", "RRULE:FREQ=WEEKLY;COUNT=4")
	for _, recurrenceID := range []string{"RECURRENCE-ID:20260112T080000Z", "RECURRENCE-ID;TZID=Europe/Paris:20260112T090000"} {
		t.Run(recurrenceID, func(t *testing.T) {
			override := buildVEvent("zoned-series", recurrenceID,
				"DTSTART;TZID=Europe/Berlin:20260112T150000", "DURATION:PT1H")
			h, _ := writableCalendarServer()
			mustPutCalendarObject(t, h, "series.ics", buildCalendarObject(master, override))
			want := []string{"/dav/calendars/1/series.ics"}
			if got := calendarQueryMatches(t, h, timeRangeFilter("20260112T140000Z", "20260112T143000Z")); !slices.Equal(got, want) {
				t.Errorf("moved instance matched %v, want %v", got, want)
			}
			if got := calendarQueryMatches(t, h, timeRangeFilter("20260112T073000Z", "20260112T083000Z")); len(got) != 0 {
				t.Errorf("replaced instance still matched: %v", got)
			}
		})
	}
}

// A TZID naming UTC is the UTC form, which the server rewrites it to, so an
// override written that way beside a UTC series is the same instance's.
func TestOverrideWithUTCTZIDBesideAUTCSeriesIsRewritten(t *testing.T) {
	body := buildCalendarObject(
		buildVEvent("utc-series", "DTSTART:20260105T090000Z", "DURATION:PT1H", "RRULE:FREQ=WEEKLY;COUNT=4"),
		buildVEvent("utc-series", "RECURRENCE-ID;TZID=UTC:20260112T090000", "DTSTART:20260112T150000Z", "DURATION:PT1H"))
	h, repo := writableCalendarServer()
	rr := mustPutCalendarObject(t, h, "utc-series.ics", body)
	if rr.Header().Get("ETag") != "" {
		t.Error("PUT returned an ETag for an object it rewrote")
	}
	if stored := repo.events[repo.key(1, "utc-series")]; stored == nil || !strings.Contains(stored.RawICAL, "RECURRENCE-ID:20260112T090000Z\r\n") {
		t.Fatalf("override not rewritten to its UTC form: %+v", stored)
	}
}

// The value type and the floating rule still hold: an override that is a
// floating time beside a zoned series, or a DATE beside a timed one, names no
// instance of it.
func TestOverrideOfAnotherValueTypeIsRefused(t *testing.T) {
	master := buildVEvent("typed-series", "DTSTART;TZID=Europe/Berlin:20260105T090000", "RRULE:FREQ=WEEKLY;COUNT=4")
	assertPutRefusedAsInvalidData(t, map[string]string{
		"floating override": buildCalendarObject(master,
			buildVEvent("typed-series", "RECURRENCE-ID:20260112T090000", "DTSTART;TZID=Europe/Berlin:20260112T100000")),
		"DATE override": buildCalendarObject(master,
			buildVEvent("typed-series", "RECURRENCE-ID;VALUE=DATE:20260112", "DTSTART;TZID=Europe/Berlin:20260112T100000")),
	})
}
