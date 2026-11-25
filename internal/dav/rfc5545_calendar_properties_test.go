package dav

import "testing"

// calendarWithHeader is a VCALENDAR whose own property lines are header, around
// one VEVENT.
func calendarWithHeader(header string) string {
	return "BEGIN:VCALENDAR\r\n" + header + buildVEvent("header") + "END:VCALENDAR\r\n"
}

// RFC 5545 §3.7.4: VERSION is "2.0", or the minimum and maximum versions an
// object needs separated by ";", so "1.0;2.0" is iCalendar 2.0.
func TestVersionMayNameAMinimumAndAMaximum(t *testing.T) {
	body := calendarWithHeader("VERSION:1.0;2.0\r\nPRODID:" + testProdID + "\r\n")
	h, repo := writableCalendarServer()
	rr := mustPutCalendarObject(t, h, "version-range.ics", body)
	assertStoredVerbatim(t, rr, repo, "header", body)
	assertPutRefusedAsInvalidData(t, map[string]string{
		"maximum other than 2.0": calendarWithHeader("VERSION:2.0;3.0\r\nPRODID:" + testProdID + "\r\n"),
		"vCalendar 1.0":          calendarWithHeader("VERSION:1.0\r\nPRODID:" + testProdID + "\r\n"),
		"minimum above 2.0":      calendarWithHeader("VERSION:3.0;2.0\r\nPRODID:" + testProdID + "\r\n"),
		"minimum not a version":  calendarWithHeader("VERSION:x;2.0\r\nPRODID:" + testProdID + "\r\n"),
	})
}

// RFC 5545 §3.6: PRODID, VERSION and CALSCALE occur once each.
func TestCalendarPropertiesOccurOnce(t *testing.T) {
	assertPutRefusedAsInvalidData(t, map[string]string{
		"two PRODID":   calendarWithHeader("VERSION:2.0\r\nPRODID:a\r\nPRODID:b\r\n"),
		"two VERSION":  calendarWithHeader("VERSION:2.0\r\nVERSION:2.0\r\nPRODID:a\r\n"),
		"two CALSCALE": calendarWithHeader("VERSION:2.0\r\nPRODID:a\r\nCALSCALE:GREGORIAN\r\nCALSCALE:GREGORIAN\r\n"),
	})
}

// Deliberate strictness under RFC 5545 §3.6, which places DTSTAMP and TZID in
// components rather than in the calendar's own properties: no known client
// writes them at VCALENDAR level, so one there is refused.
func TestComponentPropertiesAtCalendarLevelAreRefused(t *testing.T) {
	assertPutRefusedAsInvalidData(t, map[string]string{
		"DTSTAMP": calendarWithHeader("VERSION:2.0\r\nPRODID:a\r\nDTSTAMP:" + testDTStamp + "\r\n"),
		"TZID":    calendarWithHeader("VERSION:2.0\r\nPRODID:a\r\nTZID:Europe/Berlin\r\n"),
	})
}
