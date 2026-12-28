package ui

import (
	"net/url"
	"testing"
	"time"
)

// An event lasting P1D from noon in New York on 31 October 2026 ends at noon on
// 1 November, 25 hours later. The editor writes that end as a DTEND, which is
// no revision of the schedule (RFC 5545 §3.8.7.4); 24 hours later is one.
func TestSeriesEditReadsADurationsDaysOnTheLocalClock(t *testing.T) {
	tests := []struct {
		name, duration, end, want string
	}{
		{"a day left as it is", "P1D", "2026-11-01T12:00", "2"},
		{"a day cut to 24 hours", "P1D", "2026-11-01T11:00", "3"},
		{"a week left as it is", "P1W", "2026-11-07T12:00", "2"},
		{"24 hours left as they are", "PT24H", "2026-11-01T11:00", "2"},
		{"24 hours made a day", "PT24H", "2026-11-01T12:00", "3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := calendarObject("BEGIN:VEVENT\r\nUID:series\r\nDTSTAMP:20260101T000000Z\r\nSUMMARY:Series\r\nSEQUENCE:2\r\n" +
				"DTSTART;TZID=America/New_York:20261031T120000\r\nDURATION:" + tt.duration + "\r\nEND:VEVENT\r\n")
			handler, _, events, user := storedEventHandler(t, "series", raw)
			form := url.Values{"summary": {"Renamed"}, "dtstart": {"2026-10-31T12:00"}, "dtend": {tt.end}}
			requireSequences(t, updateEvent(t, handler, events, user, "series", "America/New_York", form), tt.want)
		})
	}
}

// The instance an occurrence edit starts from lasts the days of the series'
// DURATION from its own start, or of the THISANDFUTURE override governing it,
// not as long as the series' first instance.
func TestOccurrenceEditReadsADurationsDaysFromItsInstance(t *testing.T) {
	const series = "BEGIN:VEVENT\r\nUID:series\r\nDTSTAMP:20260101T000000Z\r\nSUMMARY:Series\r\nSEQUENCE:2\r\n" +
		"DTSTART;TZID=America/New_York:20261029T120000\r\nRRULE:FREQ=DAILY;COUNT=5\r\n"
	const governed = series + "DURATION:PT1H\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:series\r\nDTSTAMP:20260101T000000Z\r\nSUMMARY:Series\r\nSEQUENCE:2\r\n" +
		"RECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20261030T120000\r\n" +
		"DTSTART;TZID=America/New_York:20261030T120000\r\nDURATION:P1D\r\nEND:VEVENT\r\n"
	tests := []struct {
		name, raw, end string
		want           []string
	}{
		{"left as it is", series + "DURATION:P1D\r\nEND:VEVENT\r\n", "2026-11-01T12:00", []string{"2", "2"}},
		{"cut to 24 hours", series + "DURATION:P1D\r\nEND:VEVENT\r\n", "2026-11-01T11:00", []string{"2", "3"}},
		{"governed, left as it is", governed, "2026-11-01T12:00", []string{"2", "2", "2"}},
		{"governed, cut to 24 hours", governed, "2026-11-01T11:00", []string{"2", "2", "3"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, _, events, user := storedEventHandler(t, "series", calendarObject(tt.raw))
			form := url.Values{
				"summary": {"Renamed"}, "dtstart": {"2026-10-31T12:00"}, "dtend": {tt.end},
				"edit_scope": {"occurrence"}, "recurrence_id": {"2026-10-31T12:00"}, "recurrence_timezone": {"America/New_York"},
			}
			requireSequences(t, updateEvent(t, handler, events, user, "series", "America/New_York", form), tt.want...)
		})
	}
}

// Turning a series all-day gives an override of its own length the whole days
// that length covers on the local clock: a day over a 25-hour day is one, and
// an override as long as the series' instances takes their new length.
func TestSeriesMadeAllDayCountsAnOverridesDays(t *testing.T) {
	previous := []string{"DTSTART;TZID=America/New_York:20261030T120000", "DURATION:P1DT2H"}
	master := []string{"DTSTART;VALUE=DATE:20261030", "DTEND;VALUE=DATE:20261104"}
	const day = 24 * time.Hour
	for _, tt := range []struct {
		override string
		want     time.Duration
	}{
		{"DURATION:P1D", day},
		{"DURATION:P1DT13H", 2 * day},
		{"DURATION:P1DT2H", 5 * day},
		{"DTEND;TZID=America/New_York:20261101T120000", day},
	} {
		move, moved := newSeriesMove(previous, master, nil)
		if !moved {
			t.Fatal("the series is not moved")
		}
		start := time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)
		if got, ok := move.retypedLength([]string{tt.override}, start, previous, master); !ok || got != tt.want {
			t.Errorf("%s: length = %v, %v, want %v", tt.override, got, ok, tt.want)
		}
	}
}

// The listing keeps a series as long as an instance of it can still be seen,
// so the length it counts is never shorter than the instance's: a day of a
// DURATION is as long as the zone of its start can have it, one beside a DATE
// or in UTC exactly 24 hours, and an exact one never longer than it says.
func TestListedLengthIsNeverShorterThanTheInstance(t *testing.T) {
	const newYork = "DTSTART;TZID=America/New_York:20261031T120000"
	for _, tt := range []struct {
		dtstart, duration string
		atLeast, atMost   time.Duration
	}{
		{newYork, "DURATION:P1D", 25 * time.Hour, 72 * time.Hour},
		{newYork, "DURATION:PT24H", 24 * time.Hour, 24 * time.Hour},
		{"DTSTART:20261031T160000Z", "DURATION:P1D", 24 * time.Hour, 24 * time.Hour},
		{"DTSTART:20261031T160000", "DURATION:P1D", 24 * time.Hour, 24 * time.Hour},
		{"DTSTART;VALUE=DATE:20261031", "DURATION:P1D", 24 * time.Hour, 24 * time.Hour},
		{newYork, "DURATION:-P1D", 0, 0},
	} {
		got := eventComponentTimes{dtstart: tt.dtstart, duration: tt.duration}.length()
		if got < tt.atLeast || got > tt.atMost {
			t.Errorf("%s with %s: length = %v, want %v to %v", tt.dtstart, tt.duration, got, tt.atLeast, tt.atMost)
		}
	}

	period := readEventSeries([]string{"BEGIN:VEVENT", "DTSTART;TZID=America/New_York:20261001T120000", "DURATION:PT1H",
		"RDATE;VALUE=PERIOD;TZID=America/New_York:20261031T120000/P1D", "END:VEVENT"})
	end := time.Date(2026, 11, 1, 1, 0, 0, 0, time.UTC)
	if len(period.explicitEnds) == 0 || period.explicitEnds[0].date.Before(end) {
		t.Errorf("explicit ends = %v, want the period's no earlier than %v", period.explicitEnds, end)
	}
}
