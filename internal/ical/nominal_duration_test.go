package ical

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

const newYork = "America/New_York"

func newYorkClock(t *testing.T) LocalClock {
	t.Helper()
	loc, ok := HostLocation(newYork)
	if !ok {
		t.Fatalf("no host zone %s", newYork)
	}
	return hostClock{loc: loc}
}

func instantOf(t *testing.T, value string) time.Time {
	t.Helper()
	instant, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatal(err)
	}
	return instant
}

// The clocks of New York go forward at 02:00 on 8 March 2026 and back at 02:00
// on 1 November. A nominal day keeps the time of day across either, and an
// exact one is 24 elapsed hours (RFC 5545 §3.3.6).
func TestDurationAfterCountsDaysOnTheLocalClock(t *testing.T) {
	clock := newYorkClock(t)
	tests := []struct {
		name, start, duration string
		clock                 LocalClock
		want                  string
	}{
		{"day over a 23-hour day", "2026-03-07T17:00:00Z", "P1D", clock, "2026-03-08T16:00:00Z"},
		{"day over a 25-hour day", "2026-10-31T16:00:00Z", "P1D", clock, "2026-11-01T17:00:00Z"},
		{"week over a 25-hour day", "2026-10-28T16:00:00Z", "P1W", clock, "2026-11-04T17:00:00Z"},
		{"hours after the day", "2026-03-07T17:00:00Z", "P1DT2H", clock, "2026-03-08T18:00:00Z"},
		{"24 hours in spring", "2026-03-07T17:00:00Z", "PT24H", clock, "2026-03-08T17:00:00Z"},
		{"24 hours in autumn", "2026-10-31T16:00:00Z", "PT24H", clock, "2026-11-01T16:00:00Z"},
		{"onto a skipped local time", "2026-03-07T07:30:00Z", "P1D", clock, "2026-03-08T07:30:00Z"},
		{"onto a repeated local time", "2026-10-31T05:30:00Z", "P1D", clock, "2026-11-01T05:30:00Z"},
		{"from the second of a repeated local time", "2026-11-01T06:30:00Z", "P1D", clock, "2026-11-02T06:30:00Z"},
		{"on UTC's clock", "2026-03-07T17:00:00Z", "P1D", UTCClock, "2026-03-08T17:00:00Z"},
		{"on no clock", "2026-03-07T17:00:00Z", "P1D", nil, "2026-03-08T17:00:00Z"},
		{"back a day in spring", "2026-03-08T16:00:00Z", "-P1D", clock, "2026-03-07T17:00:00Z"},
		{"back a day, then hours", "2026-03-08T07:30:00Z", "-P1DT2H", clock, "2026-03-07T06:30:00Z"},
		{"zero", "2026-03-08T16:00:00Z", "PT0S", clock, "2026-03-08T16:00:00Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			duration, ok := ParseDuration(tt.duration)
			if !ok {
				t.Fatalf("ParseDuration(%q) refused", tt.duration)
			}
			start, want := instantOf(t, tt.start), instantOf(t, tt.want)
			got := duration.After(start, tt.clock)
			if !got.Equal(want) {
				t.Errorf("%s after %s = %s, want %s", tt.duration, tt.start, got.UTC(), want)
			}
			if moved, longest := got.Sub(start).Abs(), duration.LongestOn(tt.clock); moved > longest {
				t.Errorf("%s moves %v, past its LongestOn %v", tt.duration, moved, longest)
			}
		})
	}
}

// Only a duration with nominal days on a clock that can change is widened, and
// the widening of the longest one saturates.
func TestLongestOnWidensOnlyNominalDaysOnAChangingClock(t *testing.T) {
	clock := newYorkClock(t)
	for _, tt := range []struct {
		duration Duration
		clock    LocalClock
		want     time.Duration
	}{
		{Duration{Time: 24 * time.Hour}, clock, 24 * time.Hour},
		{Duration{Days: 1}, UTCClock, 24 * time.Hour},
		{Duration{Days: 1}, nil, 24 * time.Hour},
		{Duration{Days: -1}, clock, 24*time.Hour + maxOffsetChange},
		{Duration{Days: 106751}, clock, 1<<63 - 1},
	} {
		if got := tt.duration.LongestOn(tt.clock); got != tt.want {
			t.Errorf("%+v.LongestOn(%v) = %v, want %v", tt.duration, tt.clock, got, tt.want)
		}
	}
}

func newYorkSeries(components ...string) string {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n")
	for _, lines := range components {
		b.WriteString("BEGIN:VEVENT\r\nUID:nominal\r\nDTSTAMP:20260101T000000Z\r\n")
		b.WriteString(strings.ReplaceAll(lines, "\n", "\r\n") + "\r\nEND:VEVENT\r\n")
	}
	b.WriteString("END:VCALENDAR\r\n")
	return b.String()
}

// Every way a recurrence set gives an instance its length counts the nominal
// days of a DURATION from that instance's own start: the series' DURATION, a
// PERIOD RDATE's, an override's, the series' length an override inherits, and
// a RANGE=THISANDFUTURE override's for each instance it governs. A length
// measured to a DTEND stays elapsed time.
func TestRecurringInstancesEndByNominalDaysFromTheirOwnStart(t *testing.T) {
	const master = "DTSTART;TZID=America/New_York:20261030T120000\nRRULE:FREQ=DAILY;COUNT=4\n"
	oneDay, elapsedDay := Duration{Days: 1}, ExactDuration(24*time.Hour)
	tests := []struct {
		name       string
		components []string
		length     Duration
		want       string
	}{
		{"series DURATION", []string{master + "DURATION:P1D"}, oneDay,
			"10-30T16>10-31T16 10-31T16>11-01T17 11-01T17>11-02T17 11-02T17>11-03T17"},
		{"series DTEND", []string{master + "DTEND;TZID=America/New_York:20261031T120000"}, elapsedDay,
			"10-30T16>10-31T16 10-31T16>11-01T16 11-01T17>11-02T17 11-02T17>11-03T17"},
		{"override inheriting the DURATION", []string{master + "DURATION:P1D",
			"RECURRENCE-ID;TZID=America/New_York:20261030T120000\nDTSTART;TZID=America/New_York:20261031T130000"}, oneDay,
			"10-31T16>11-01T17 10-31T17>11-01T18 11-01T17>11-02T17 11-02T17>11-03T17"},
		{"override with a DURATION of its own", []string{master + "DURATION:PT1H",
			"RECURRENCE-ID;TZID=America/New_York:20261031T120000\nDTSTART;TZID=America/New_York:20261031T130000\nDURATION:P1D"}, ExactDuration(time.Hour),
			"10-30T16>10-30T17 10-31T17>11-01T18 11-01T17>11-01T18 11-02T17>11-02T18"},
		{"THISANDFUTURE with a DURATION", []string{master + "DURATION:PT1H",
			"RECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20261030T120000\nDTSTART;TZID=America/New_York:20261030T130000\nDURATION:P1D"}, ExactDuration(time.Hour),
			"10-30T17>10-31T17 10-31T17>11-01T18 11-01T18>11-02T18 11-02T18>11-03T18"},
		{"RDATE with a duration", []string{"DTSTART;TZID=America/New_York:20261020T120000\nDURATION:PT1H\n" +
			"RDATE;VALUE=PERIOD;TZID=America/New_York:20261031T120000/P1D,20261105T120000/PT24H"}, ExactDuration(time.Hour),
			"10-20T16>10-20T17 10-31T16>11-01T17 11-05T17>11-06T17"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := statedStart(t, tt.components[0])
			periods, err := RecurringBusyPeriods(newYorkSeries(tt.components...), start, tt.length,
				instantOf(t, "2026-10-01T00:00:00Z"), instantOf(t, "2026-12-01T00:00:00Z"), 100, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			slices.SortFunc(periods, func(a, b BusyPeriod) int { return a.Start.Compare(b.Start) })
			var got []string
			for _, period := range periods {
				got = append(got, fmt.Sprintf("%s>%s", period.Start.UTC().Format("01-02T15"), period.End.UTC().Format("01-02T15")))
			}
			if joined := strings.Join(got, " "); joined != tt.want {
				t.Errorf("instances\n got %s\nwant %s", joined, tt.want)
			}
		})
	}
}

// statedStart is the instant of the DTSTART the content lines open with.
func statedStart(t *testing.T, lines string) time.Time {
	t.Helper()
	keyPart, value, _ := strings.Cut(strings.Split(lines, "\n")[0], ":")
	start, ok := ParsePropertyDateTimeLocal(keyPart, value)
	if !ok {
		t.Fatalf("unreadable %s", lines)
	}
	return start
}

// The scan a rule is walked by reaches far enough back for the instance a
// 25-hour day makes longer than its duration's 24-hour reading: the instance of
// 31 October is the only one in progress in the hour asked for.
func TestRecurrenceScanReachesTheHourANominalDayGains(t *testing.T) {
	raw := newYorkSeries("DTSTART;TZID=America/New_York:20201031T120000\nRRULE:FREQ=YEARLY\nDURATION:P1D")
	start := statedStart(t, "DTSTART;TZID=America/New_York:20201031T120000")
	periods, err := RecurringBusyPeriods(raw, start, Duration{Days: 1}, instantOf(t, "2026-11-01T16:30:00Z"), instantOf(t, "2026-11-01T17:00:00Z"), 100, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(periods) != 1 || !periods[0].End.Equal(instantOf(t, "2026-11-01T17:00:00Z")) {
		t.Fatalf("periods = %+v, want the instance ending 2026-11-01T17:00:00Z", periods)
	}
}

// The stored bound is never earlier than the end the readers give the last
// instance, whether the object recurs or stands beside an override alone.
func TestConservativeRecurrenceBoundsReachNominalEnds(t *testing.T) {
	const override = "RECURRENCE-ID;TZID=America/New_York:20260101T120000\nDTSTART;TZID=America/New_York:20260101T120000\nDURATION:PT1H"
	for _, tt := range []struct {
		name       string
		components []string
		end        string
	}{
		{"UNTIL", []string{"DTSTART;TZID=America/New_York:20261001T120000\nRRULE:FREQ=DAILY;UNTIL=20261031T160000Z\nDURATION:P1D"}, "2026-11-01T17:00:00Z"},
		{"COUNT", []string{"DTSTART;TZID=America/New_York:20261030T120000\nRRULE:FREQ=DAILY;COUNT=2\nDURATION:P1D"}, "2026-11-01T17:00:00Z"},
		{"COUNT of the longest instances", []string{"DTSTART;TZID=America/New_York:20261030T120000\nRRULE:FREQ=DAILY;COUNT=2\nDURATION:P106750D"}, "2319-02-08T17:00:00Z"},
		{"single instance", []string{"DTSTART;TZID=America/New_York:20261031T120000\nDURATION:P1D", override}, "2026-11-01T17:00:00Z"},
		{"override", []string{"DTSTART;TZID=America/New_York:20260101T120000\nRRULE:FREQ=DAILY;COUNT=2\nDURATION:PT1H",
			"RECURRENCE-ID;TZID=America/New_York:20260102T120000\nDTSTART;TZID=America/New_York:20261031T120000\nDURATION:P1D"}, "2026-11-01T17:00:00Z"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bounds := ConservativeRecurrenceBounds(newYorkSeries(tt.components...))
			if bounds.UntilUnknown || bounds.Until == nil {
				t.Fatalf("bounds = %+v, want a known end", bounds)
			}
			if want := instantOf(t, tt.end); bounds.Until.Before(want) {
				t.Errorf("Until = %s, before the last end %s", bounds.Until.UTC(), want)
			}
		})
	}
}
