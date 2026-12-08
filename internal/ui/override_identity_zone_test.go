package ui

import (
	"slices"
	"testing"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/ui/utils"
)

// RFC 5545 §3.8.4.4 lets an override name its instance in UTC whatever zone
// the series is written in, and Outlook writes it so. An occurrence edit of a
// series in a zone only the object defines builds its RECURRENCE-ID in that
// zone, and still finds the stored override of the same instance, reading the
// zone through the object's own definition.
func TestOccurrenceEditFindsAUTCOverrideOfASeriesInTheObjectsOwnZone(t *testing.T) {
	raw := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Client//EN\r\n" +
		"BEGIN:VTIMEZONE\r\nTZID:Custom Plus Five\r\nBEGIN:STANDARD\r\nDTSTART:19700101T000000\r\n" +
		"TZOFFSETFROM:+0500\r\nTZOFFSETTO:+0500\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\n" +
		"BEGIN:VEVENT\r\nUID:series\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=Custom Plus Five:20260105T090000\r\n" +
		"DURATION:PT1H\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:series\r\nDTSTAMP:20260101T000000Z\r\nRECURRENCE-ID:20260112T040000Z\r\n" +
		"DTSTART;TZID=Custom Plus Five:20260112T150000\r\nDURATION:PT1H\r\nSUMMARY:Moved\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	object := ical.UnfoldLines(raw)
	_, components, _ := utils.SplitComponentLines(object)
	edited := []string{"BEGIN:VEVENT", "UID:series", "RECURRENCE-ID;TZID=Custom Plus Five:20260112T090000",
		"DTSTART;TZID=Custom Plus Five:20260112T160000", "END:VEVENT"}
	source := (&Handler{}).overrideSourceOf(raw, object, components, edited)
	if !slices.Contains(source.previous, "SUMMARY:Moved") || !source.replacesPrevious(edited) {
		t.Fatalf("occurrence edit did not find the stored UTC override: previous = %q", source.previous)
	}
}
