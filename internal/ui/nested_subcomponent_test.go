package ui

import (
	"testing"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 9073 §7: a PARTICIPANT or VLOCATION nested in an event carries its own
// UID, SUMMARY, DESCRIPTION and LOCATION, which describe it, not the event, so
// the calendar view reads the event's own properties past them.
func TestCalendarViewReadsTheEventPastItsNestedComponents(t *testing.T) {
	raw := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//p//EN\r\nBEGIN:VEVENT\r\nUID:evt\r\nDTSTAMP:20260101T000000Z\r\n" +
		"DTSTART:20260105T090000Z\r\nBEGIN:PARTICIPANT\r\nUID:p1\r\nPARTICIPANT-TYPE:SPEAKER\r\nSUMMARY:Jane speaks\r\n" +
		"DESCRIPTION:Bio of Jane\r\nBEGIN:VLOCATION\r\nUID:loc0\r\nLOCATION:Stage\r\nEND:VLOCATION\r\nEND:PARTICIPANT\r\n" +
		"DTEND:20260105T100000Z\r\nSUMMARY:Board meeting\r\nDESCRIPTION:Quarterly\r\nLOCATION:HQ\r\n" +
		"BEGIN:VLOCATION\r\nUID:loc1\r\nNAME:Room 1\r\nLOCATION:Annex\r\nEND:VLOCATION\r\n" +
		"END:VEVENT\r\nEND:VCALENDAR\r\n"
	lines := ical.UnfoldLines(raw)
	zones := calendarEventZones{times: ical.NewObjectTimes(lines, nil, nil)}
	got := parseCalendarEventMetadata(store.Event{UID: "evt"}, lines, &zones)
	if got.UID != "evt" || got.Summary != "Board meeting" || got.Description != "Quarterly" || got.Location != "HQ" {
		t.Errorf("read UID %q, SUMMARY %q, DESCRIPTION %q, LOCATION %q; want the event's own", got.UID, got.Summary, got.Description, got.Location)
	}
	if got.DTEnd == nil {
		t.Error("lost the DTEND written after a nested component")
	}
}
