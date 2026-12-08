package dav

import (
	"strings"
)

// calendarTimezoneValue returns the CALDAV:calendar-timezone value to serve.
// RFC 4791 §5.2.2 makes the value an iCalendar object, so a stored bare
// VTIMEZONE component is enveloped on the way out rather than served as a
// fragment.
func calendarTimezoneValue(tz *string) *string {
	if tz == nil || strings.TrimSpace(*tz) == "" {
		defaultTZ := defaultCalendarTimezone
		return &defaultTZ
	}
	wrapped := wrapCalendarTimezone(*tz)
	if !validCalendarTimezone(wrapped) {
		defaultTZ := defaultCalendarTimezone
		return &defaultTZ
	}
	return &wrapped
}

// wrapCalendarTimezone envelopes a bare VTIMEZONE component in a VCALENDAR,
// leaving an already-wrapped value untouched.
func wrapCalendarTimezone(value string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" || strings.HasPrefix(strings.ToUpper(trimmed), "BEGIN:VCALENDAR") {
		return value
	}
	separator := "\n"
	if strings.Contains(trimmed, "\r\n") {
		separator = "\r\n"
	}
	return strings.Join([]string{
		"BEGIN:VCALENDAR",
		"VERSION:2.0",
		"PRODID:" + calendarTimezoneProdID,
		trimmed,
		"END:VCALENDAR",
	}, separator)
}

const calendarTimezoneProdID = "-//CalCard//CalCard Calendar Server//EN"

const defaultCalendarTimezone = "BEGIN:VCALENDAR\nVERSION:2.0\nPRODID:" + calendarTimezoneProdID +
	"\nBEGIN:VTIMEZONE\nTZID:UTC\nBEGIN:STANDARD\nDTSTART:19700101T000000\nTZOFFSETFROM:+0000\nTZOFFSETTO:+0000\nTZNAME:UTC\nEND:STANDARD\nEND:VTIMEZONE\nEND:VCALENDAR"
