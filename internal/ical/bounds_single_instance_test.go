package ical

import (
	"strings"
	"testing"
	"time"
)

// singleInstanceObject is a VCALENDAR of the given top-level components, each
// the content lines between its BEGIN and END, behind privateZone.
func singleInstanceObject(component string, components ...[]string) string {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n")
	b.WriteString("BEGIN:VTIMEZONE\r\nTZID:Private/Zone\r\nBEGIN:STANDARD\r\nDTSTART:19700101T000000\r\nTZOFFSETFROM:-0500\r\nTZOFFSETTO:-0500\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\n")
	for _, lines := range components {
		b.WriteString("BEGIN:" + component + "\r\nUID:single\r\nDTSTAMP:20260101T000000Z\r\n")
		for _, line := range lines {
			b.WriteString(line + "\r\n")
		}
		b.WriteString("END:" + component + "\r\n")
	}
	b.WriteString("END:VCALENDAR\r\n")
	return b.String()
}

// The reports read a master carrying no RRULE or RDATE as an instance of its
// own beside its overrides, whether an override names its DTSTART (RFC 5545
// would have it replace that instance) or names no instance at all, so the
// bounds of such an object reach from the earliest start to the latest end of
// the master and every override together.
func TestConservativeRecurrenceBoundsCoverAMasterThatDoesNotRecur(t *testing.T) {
	master := []string{"DTSTART:20260310T100000Z", "DTEND:20260310T110000Z"}
	tests := []struct {
		name             string
		raw              string
		wantStart        string
		wantUntil        string
		wantStartUnknown bool
		wantUntilUnknown bool
	}{
		{
			name: "orphan override after the master",
			raw: singleInstanceObject("VEVENT", master,
				[]string{"RECURRENCE-ID:20260315T100000Z", "DTSTART:20260320T100000Z", "DTEND:20260320T110000Z"}),
			wantStart: "2026-03-10T10:00:00Z",
			wantUntil: "2026-03-20T11:00:00Z",
		},
		{
			name: "orphan override before the master",
			raw: singleInstanceObject("VEVENT", master,
				[]string{"RECURRENCE-ID:20260315T100000Z", "DTSTART:20260201T100000Z", "DTEND:20260201T110000Z"}),
			wantStart: "2026-02-01T10:00:00Z",
			wantUntil: "2026-03-10T11:00:00Z",
		},
		{
			name: "override naming the master's DTSTART moved later",
			raw: singleInstanceObject("VEVENT", master,
				[]string{"RECURRENCE-ID:20260310T100000Z", "DTSTART:20260401T100000Z", "DTEND:20260401T110000Z"}),
			wantStart: "2026-03-10T10:00:00Z",
			wantUntil: "2026-04-01T11:00:00Z",
		},
		{
			name: "override naming the master's DTSTART moved earlier",
			raw: singleInstanceObject("VEVENT", master,
				[]string{"RECURRENCE-ID:20260310T100000Z", "DTSTART:20260115T100000Z", "DTEND:20260115T110000Z"}),
			wantStart: "2026-01-15T10:00:00Z",
			wantUntil: "2026-03-10T11:00:00Z",
		},
		{
			name: "overrides on both sides of the master",
			raw: singleInstanceObject("VEVENT", master,
				[]string{"RECURRENCE-ID:20260301T100000Z", "DTSTART:20260305T100000Z", "DTEND:20260305T110000Z"},
				[]string{"RECURRENCE-ID:20260320T100000Z", "DTSTART:20260308T100000Z", "DTEND:20260308T120000Z"},
				[]string{"RECURRENCE-ID:20260325T100000Z", "DTSTART:20260312T100000Z", "DTEND:20260312T110000Z"}),
			wantStart: "2026-03-05T10:00:00Z",
			wantUntil: "2026-03-12T11:00:00Z",
		},
		{
			name: "master written after its override",
			raw: singleInstanceObject("VEVENT",
				[]string{"RECURRENCE-ID:20260315T100000Z", "DTSTART:20260201T100000Z", "DTEND:20260201T110000Z"},
				master),
			wantStart: "2026-02-01T10:00:00Z",
			wantUntil: "2026-03-10T11:00:00Z",
		},
		{
			name: "all-day master",
			raw: singleInstanceObject("VEVENT",
				[]string{"DTSTART;VALUE=DATE:20260310", "DTEND;VALUE=DATE:20260313"},
				[]string{"RECURRENCE-ID;VALUE=DATE:20260310", "DTSTART;VALUE=DATE:20260301", "DTEND;VALUE=DATE:20260302"}),
			wantStart: "2026-03-01T00:00:00Z",
			wantUntil: "2026-03-13T00:00:00Z",
		},
		{
			name: "master in a zone the object defines",
			raw: singleInstanceObject("VEVENT",
				[]string{"DTSTART;TZID=Private/Zone:20260310T100000", "DTEND;TZID=Private/Zone:20260310T113000"},
				[]string{"RECURRENCE-ID;TZID=Private/Zone:20260317T100000", "DTSTART:20260301T100000Z", "DTEND:20260301T110000Z"}),
			wantStart: "2026-03-01T10:00:00Z",
			wantUntil: "2026-03-10T16:30:00Z",
		},
		{
			name: "master lasting a DURATION",
			raw: singleInstanceObject("VEVENT",
				[]string{"DTSTART:20260310T100000Z", "DURATION:PT3H"},
				[]string{"RECURRENCE-ID:20260317T100000Z", "DTSTART:20260301T100000Z", "DTEND:20260301T110000Z"}),
			wantStart: "2026-03-01T10:00:00Z",
			wantUntil: "2026-03-10T13:00:00Z",
		},
		{
			// An hour beside a DATE start spans the whole day it reaches into.
			name: "all-day master lasting an hour",
			raw: singleInstanceObject("VEVENT",
				[]string{"DTSTART;VALUE=DATE:20260310", "DURATION:PT1H"},
				[]string{"RECURRENCE-ID;VALUE=DATE:20260317", "DTSTART;VALUE=DATE:20260301", "DTEND;VALUE=DATE:20260302"}),
			wantStart: "2026-03-01T00:00:00Z",
			wantUntil: "2026-03-11T00:00:00Z",
		},
		{
			// The override's own reading: neither DTEND nor DURATION leaves
			// the end to whoever reads the instance.
			name: "master without an end",
			raw: singleInstanceObject("VEVENT",
				[]string{"DTSTART:20260310T100000Z"},
				[]string{"RECURRENCE-ID:20260317T100000Z", "DTSTART:20260301T100000Z", "DTEND:20260301T110000Z"}),
			wantStart:        "2026-03-01T10:00:00Z",
			wantUntilUnknown: true,
		},
		{
			name: "master with an empty RRULE",
			raw: singleInstanceObject("VEVENT",
				[]string{"DTSTART:20260310T100000Z", "DTEND:20260310T110000Z", "RRULE:"},
				[]string{"RECURRENCE-ID:20260317T100000Z", "DTSTART:20260301T100000Z", "DTEND:20260301T110000Z"}),
			wantStart: "2026-03-01T10:00:00Z",
			wantUntil: "2026-03-10T11:00:00Z",
		},
		{
			name: "to-do master without a start",
			raw: singleInstanceObject("VTODO",
				[]string{"DUE:20260310T100000Z"},
				[]string{"RECURRENCE-ID:20260317T100000Z", "DTSTART:20260301T100000Z", "DURATION:PT1H"}),
			wantStart:        "2026-03-01T10:00:00Z",
			wantStartUnknown: true,
			wantUntilUnknown: true,
		},
		{
			name: "journal master",
			raw: singleInstanceObject("VJOURNAL",
				[]string{"DTSTART:20260410T100000Z"},
				[]string{"RECURRENCE-ID:20260317T100000Z", "DTSTART:20260301T100000Z", "DURATION:PT1H"}),
			wantStart:        "2026-03-01T10:00:00Z",
			wantUntilUnknown: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ConservativeRecurrenceBounds(tc.raw)
			if !got.Recurring {
				t.Fatal("Recurring = false, want true")
			}
			if got.StartUnknown != tc.wantStartUnknown || got.UntilUnknown != tc.wantUntilUnknown {
				t.Fatalf("StartUnknown, UntilUnknown = %v, %v, want %v, %v", got.StartUnknown, got.UntilUnknown, tc.wantStartUnknown, tc.wantUntilUnknown)
			}
			if want := mustParseBoundsTime(t, tc.wantStart); got.Start == nil || !got.Start.Equal(want) {
				t.Errorf("Start = %v, want %v", got.Start, want)
			}
			if tc.wantUntilUnknown {
				return
			}
			if want := mustParseBoundsTime(t, tc.wantUntil); got.Until == nil || !got.Until.Equal(want) {
				t.Errorf("Until = %v, want %v", got.Until, want)
			}
		})
	}
}

// A series' own bounds already reach its DTSTART, so the reading of a master
// that does not recur leaves every object whose master recurs as it was.
func TestConservativeRecurrenceBoundsOfARecurringMasterIgnoreTheSingleInstanceReading(t *testing.T) {
	raw := singleInstanceObject("VEVENT",
		[]string{"DTSTART:20260310T100000Z", "DTEND:20260310T110000Z", "RRULE:FREQ=DAILY;COUNT=3"},
		[]string{"RECURRENCE-ID:20260311T100000Z", "DTSTART:20260401T100000Z", "DTEND:20260401T110000Z"})
	got := ConservativeRecurrenceBounds(raw)
	wantStart, wantUntil := time.Date(2026, 3, 10, 10, 0, 0, 0, time.UTC), time.Date(2026, 4, 1, 11, 0, 0, 0, time.UTC)
	if !got.Recurring || got.StartUnknown || got.UntilUnknown || got.Start == nil || !got.Start.Equal(wantStart) || got.Until == nil || got.Until.Before(wantUntil) {
		t.Fatalf("bounds = %+v, want from %s to at least %s", got, wantStart, wantUntil)
	}
}

// componentOccupies is the span one top-level component writes for itself,
// read as the DAV layer reads a component standing alone: from its DTSTART to
// the end EventEnd gives it, a DATE in UTC. ok is false for a component whose
// DTSTART does not resolve.
func componentOccupies(times *ObjectTimes, component *Component) (start, end time.Time, ok bool) {
	dtstart, found := ComponentProperty(component, "DTSTART")
	if !found {
		return time.Time{}, time.Time{}, false
	}
	start, ok = times.ResolvePropertyTime(dtstart.KeyPart, dtstart.Value)
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	extent := EventEnd{Start: start, StartIsDate: len(strings.TrimSpace(dtstart.Value)) == len(DateLayout)}
	if extent.StartIsDate {
		extent.StartDate = CivilDate(start)
	} else {
		extent.Clock = times.LocalClock(dtstart.KeyPart, dtstart.Value)
	}
	if dtend, found := ComponentProperty(component, "DTEND"); found {
		if resolved, ok := times.ResolvePropertyTime(dtend.KeyPart, dtend.Value); ok {
			extent.End, extent.HasEnd = resolved, true
			if len(strings.TrimSpace(dtend.Value)) == len(DateLayout) {
				extent.EndDate = CivilDate(resolved)
			}
		}
	}
	if duration, found := ComponentProperty(component, "DURATION"); found {
		extent.Duration, extent.HasDuration = ParseDuration(duration.Value)
	}
	return start, extent.OccurrenceEnd(func(date time.Time) time.Time { return date }), true
}

// The stored bounds of every recurring object contain every instance the
// exact readers place it at: each instance the recurrence visitor generates
// from its master, and each component standing for itself, as the DAV layer
// reads a master carrying no RRULE or RDATE and each of its overrides.
func TestConservativeRecurrenceBoundsContainEveryInstanceTheReadersPlace(t *testing.T) {
	type period struct{ start, end time.Time }
	shapes := map[string][][]string{}
	add := func(name string, components ...[]string) { shapes[name] = components }
	masters := map[string][]string{
		"timed":            {"DTSTART:20260310T100000Z", "DTEND:20260310T110000Z"},
		"all-day":          {"DTSTART;VALUE=DATE:20260310", "DTEND;VALUE=DATE:20260312"},
		"zoned":            {"DTSTART;TZID=Private/Zone:20260310T220000", "DTEND;TZID=Private/Zone:20260310T233000"},
		"duration":         {"DTSTART:20260310T100000Z", "DURATION:P2DT3H"},
		"all-day duration": {"DTSTART;VALUE=DATE:20260310", "DURATION:PT1H"},
		"floating":         {"DTSTART:20260310T230000", "DTEND:20260311T010000"},
		"over a fall back": {"DTSTART;TZID=America/New_York:20261031T120000", "DURATION:P1DT3H"},
	}
	overrides := map[string][]string{
		"before":         {"RECURRENCE-ID:20260320T100000Z", "DTSTART:20260201T100000Z", "DTEND:20260201T110000Z"},
		"after":          {"RECURRENCE-ID:20260320T100000Z", "DTSTART:20260420T100000Z", "DTEND:20260420T110000Z"},
		"overlapping":    {"RECURRENCE-ID:20260320T100000Z", "DTSTART:20260310T103000Z", "DTEND:20260310T104500Z"},
		"all-day before": {"RECURRENCE-ID;VALUE=DATE:20260320", "DTSTART;VALUE=DATE:20260301", "DTEND;VALUE=DATE:20260302"},
		"no end":         {"RECURRENCE-ID:20260320T100000Z", "DTSTART:20260401T100000Z"},
	}
	for masterName, master := range masters {
		for overrideName, override := range overrides {
			add(masterName+" master, orphan override "+overrideName, master, override)
			replacing := append([]string{"RECURRENCE-ID" + strings.TrimPrefix(master[0], "DTSTART")}, override[1:]...)
			add(masterName+" master, override replacing it "+overrideName, master, replacing)
		}
		add(masterName+" master, overrides either side", master, overrides["before"], overrides["after"])
		add(masterName+" master with COUNT, override after", append(append([]string{}, master...), "RRULE:FREQ=WEEKLY;COUNT=3"), overrides["after"])
		add(masterName+" master with UNTIL, override before", append(append([]string{}, master...), "RRULE:FREQ=DAILY;UNTIL=20260320T000000Z"), overrides["before"])
		add(masterName+" master with RDATE, override after", append(append([]string{}, master...), "RDATE:20260315T100000Z"), overrides["after"])
	}
	add("overrides alone", overrides["before"], overrides["after"])

	for name, components := range shapes {
		t.Run(name, func(t *testing.T) {
			raw := singleInstanceObject("VEVENT", components...)
			bounds := ConservativeRecurrenceBounds(raw)
			if !bounds.Recurring {
				t.Fatal("Recurring = false for an object carrying an override")
			}
			low, high := RecurrenceStartSentinel, RecurrenceUntilSentinel
			if !bounds.StartUnknown {
				low = *bounds.Start
			}
			if !bounds.UntilUnknown {
				high = *bounds.Until
			}

			var placed []period
			lines := UnfoldLines(raw)
			times := NewObjectTimes(lines, nil, nil)
			parsed := componentsNamedFromLines(lines, "VEVENT")
			for i := range parsed {
				if start, end, ok := componentOccupies(times, &parsed[i]); ok {
					placed = append(placed, period{start, end})
				}
			}
			master := primaryOf(parsed)
			if start, end, ok := componentOccupies(times, master); ok {
				resolve := privateZoneResolver{tzid: "Private/Zone", loc: time.FixedZone("Private/Zone", -5*60*60)}
				instances, err := collectRecurrenceInstances(raw, "VEVENT", start, end.Sub(start), RecurrenceStartSentinel, RecurrenceUntilSentinel, MaxRecurrenceInstances+2, resolve)
				if err != nil {
					t.Fatalf("expand: %v", err)
				}
				for _, instance := range instances {
					placed = append(placed, period{instance.Start, instance.End})
				}
			}
			for _, p := range placed {
				if p.start.Before(low) || p.end.After(high) {
					t.Errorf("the readers place an instance from %s to %s, outside the bounds [%s, %s]", p.start, p.end, low, high)
				}
			}
		})
	}
}
