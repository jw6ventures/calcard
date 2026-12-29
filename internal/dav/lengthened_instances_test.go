package dav

import (
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/calobject"
)

// A RANGE=THISANDFUTURE override lengthening the instances of a series whose
// DURATION counts days on a local clock leaves each of them found in every hour
// it lasts, by each report and by the views' listing.
func TestInstancesAnOverrideLengthensAreFoundThroughoutTheirLength(t *testing.T) {
	daily := []string{newYorkAt("DTSTART", "20260601T100000"), "DURATION:P1D", "RRULE:FREQ=DAILY;COUNT=4"}
	for _, tt := range []struct {
		name        string
		series      []string
		slot        string
		overrideEnd string
		instances   []calobject.Instance
	}{
		{"by half a day", daily, "20260603T100000", newYorkAt("DTEND", "20260604T220000"),
			lengthenedInstances(t, 24*time.Hour, 36*time.Hour)},
		{"to two days", daily, "20260603T100000", newYorkAt("DTEND", "20260605T100000"),
			lengthenedInstances(t, 24*time.Hour, 48*time.Hour)},
		{"to seven days", daily, "20260603T100000", newYorkAt("DTEND", "20260610T100000"),
			lengthenedInstances(t, 24*time.Hour, 7*24*time.Hour)},
		{"from a week to ten days", []string{newYorkAt("DTSTART", "20260601T100000"), "DURATION:P1W", "RRULE:FREQ=WEEKLY;COUNT=4"},
			"20260615T100000", newYorkAt("DTEND", "20260625T100000"), lengthenedInstances(t, 7*24*time.Hour, 10*24*time.Hour)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			raw := zeroLengthCalendar(
				nominalEvent(tt.series...),
				nominalEvent("RECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:"+tt.slot, newYorkAt("DTSTART", tt.slot), tt.overrideEnd))
			last := tt.instances[len(tt.instances)-1]
			for hour := last.Start; hour.Before(last.End); hour = hour.Add(time.Hour) {
				assertFoundIn(t, raw, hour, hour.Add(time.Hour), tt.instances)
			}
		})
	}
}

// lengthenedInstances are the four instances of a series starting at 10:00 in
// New York on 1 June 2026, one every length, whose last two an override makes
// last lengthened.
func lengthenedInstances(t *testing.T, length, lengthened time.Duration) []calobject.Instance {
	t.Helper()
	first := mustUTC(t, "20260601T140000Z")
	var instances []calobject.Instance
	for i, lasts := range []time.Duration{length, length, lengthened, lengthened} {
		start := first.Add(time.Duration(i) * length)
		instances = append(instances, calobject.Instance{RecurrenceID: start, Start: start, End: start.Add(lasts)})
	}
	return instances
}

// assertFoundIn checks that every surface reading [start, end) of raw, busy
// throughout, returns the ones of instances that overlap it and no others.
func assertFoundIn(t *testing.T, raw string, start, end time.Time, instances []calobject.Instance) {
	t.Helper()
	const layout = "20060102T150405Z"
	rangeStart, rangeEnd := start.Format(layout), end.Format(layout)
	var want []calobject.Instance
	var wantStarts []string
	for _, instance := range instances {
		if instance.Start.Before(end) && instance.End.After(start) {
			want = append(want, instance)
			wantStarts = append(wantStarts, "DTSTART:"+instance.Start.Format(layout))
		}
	}

	assertZonedQuery(t, "", raw, rangeStart, rangeEnd, true)

	code, body := zonedReport(t, "", raw, freeBusyQuery(rangeStart, rangeEnd))
	if code != 200 {
		t.Fatalf("free-busy status = %d, body %s", code, body)
	}
	if busy := parsedFreeBusyPeriods(t, body); len(busy) != 1 || busy[0].start.After(start) || busy[0].end.Before(end) {
		t.Errorf("busy periods in [%s, %s) = %+v, want all of it busy", rangeStart, rangeEnd, busy)
	}

	listed := EventInstances(raw, start, end, nil)
	if !listed.Complete || len(listed.Instances) != len(want) {
		t.Errorf("EventInstances in [%s, %s) = %+v, want %v and complete", rangeStart, rangeEnd, listed, want)
	} else {
		for i, instance := range want {
			if got := listed.Instances[i]; !got.Start.Equal(instance.Start) || !got.End.Equal(instance.End) {
				t.Errorf("EventInstances in [%s, %s) lists %v, want %v", rangeStart, rangeEnd, got, instance)
			}
		}
	}

	assertExpandedExtents(t, raw, rangeStart, rangeEnd, expandedExtents{wanted: wantStarts, want: want})
}
