package dav

import (
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// recurringTimeRangeComponents are the components whose recurrence set a
// time-range test expands. §9.9 requires every instance to be considered;
// VFREEBUSY and VALARM carry no recurrence pattern of their own.
var recurringTimeRangeComponents = nameSet("VEVENT", "VTODO", "VJOURNAL")

// openTimeRangeEnd reports whether the end of a range is the +infinity RFC 4791
// §9.9 gives an omitted CALDAV:time-range attribute rather than an instant the
// client spelled. The two are told apart by the value alone because every
// spelled endpoint is first checked against CALDAV:max-date-time, which the
// sentinel calendarTimeRangeBounds substitutes sits far beyond: no request can
// name this instant itself.
func openTimeRangeEnd(end time.Time) bool {
	_, maxTime := ical.DateLimits()
	return end.After(maxTime)
}

// calendarTimeRangeComponents and calendarTimeRangeProperties are the
// components and properties RFC 4791 §9.9 defines an overlap test for. A
// CALDAV:time-range naming anything else has no defined result.
var calendarTimeRangeComponents = nameSet("VEVENT", "VTODO", "VJOURNAL", "VFREEBUSY", "VALARM")

// calendarTimeRangeBounds resolves a CALDAV:time-range to the instants it
// spans. RFC 4791 §9.9 requires both attributes to be a "date with UTC time",
// so a DATE, a floating DATE-TIME, or a numeric offset is refused rather than
// interpreted; an omitted attribute means -infinity or +infinity, and at least
// one has to be present.
func calendarTimeRangeBounds(tr *timeRange) (time.Time, time.Time, bool) {
	if tr == nil {
		return time.Time{}, time.Time{}, false
	}

	hasStart := strings.TrimSpace(tr.Start) != ""
	hasEnd := strings.TrimSpace(tr.End) != ""
	if !hasStart && !hasEnd {
		return time.Time{}, time.Time{}, false
	}

	var start time.Time
	var ok bool
	if hasStart {
		start, ok = parseUTCDateTime(tr.Start)
		if !ok {
			return time.Time{}, time.Time{}, false
		}
	}

	end := ical.RecurrenceUntilSentinel
	if hasEnd {
		end, ok = parseUTCDateTime(tr.End)
		if !ok {
			return time.Time{}, time.Time{}, false
		}
	}
	if hasStart && !end.After(start) {
		return time.Time{}, time.Time{}, false
	}
	return start, end, true
}

// parseUTCDateTime accepts only the iCalendar "date with UTC time" spelling.
func parseUTCDateTime(value string) (time.Time, bool) {
	value = strings.TrimSpace(value)
	if form, ok := parseICalDateForm(value); !ok || form != icalUTCDateTime {
		return time.Time{}, false
	}
	parsed, err := ical.ParseDateTime(value)
	return parsed, err == nil
}

// closedCalendarRangeBounds is calendarTimeRangeBounds with both endpoints
// required. RFC 4791 §9.6.5 through §9.6.7 declare start and end #REQUIRED, so
// the open range a CALDAV:time-range permits does not reach them; the value
// form and the ordering rule are the same.
func closedCalendarRangeBounds(from, until string) (time.Time, time.Time, bool) {
	if strings.TrimSpace(from) == "" || strings.TrimSpace(until) == "" {
		return time.Time{}, time.Time{}, false
	}
	start, ok := parseUTCDateTime(from)
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	end, ok := parseUTCDateTime(until)
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	if !end.After(start) {
		return time.Time{}, time.Time{}, false
	}
	return start, end, true
}
