package dav

import (
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// requireWithinBudget checks that the cache holds no more than its budget.
func requireWithinBudget(t *testing.T, onsets *ical.TimezoneOnsets) {
	t.Helper()
	if s := onsets.Stats(); s.Held > s.Budget {
		t.Fatalf("holding %d units, want at most %d", s.Held, s.Budget)
	}
}

// weekNumberedZoneObject is an event at start in a zone whose onsets are
// numbered by ISO week: +01:00 from the Monday of week 1, whose first day
// falls in the year before in 2025 (29 December), back to +00:00 on the
// Friday of week 2.
func weekNumberedZoneObject(start, end string) string {
	return wrapCalendar(
		"VERSION:2.0", "PRODID:-//Client//EN",
		"BEGIN:VTIMEZONE", "TZID:Week Zone",
		"BEGIN:DAYLIGHT", "DTSTART:20200106T020000", "RRULE:FREQ=YEARLY;BYWEEKNO=1;BYDAY=MO;WKST=MO",
		"TZOFFSETFROM:+0000", "TZOFFSETTO:+0100", "END:DAYLIGHT",
		"BEGIN:STANDARD", "DTSTART:20200110T020000", "RRULE:FREQ=YEARLY;BYWEEKNO=2;BYDAY=FR;WKST=MO",
		"TZOFFSETFROM:+0100", "TZOFFSETTO:+0000", "END:STANDARD",
		"END:VTIMEZONE",
		"BEGIN:VEVENT", "UID:week", "DTSTAMP:20250101T000000Z",
		"DTSTART;TZID=Week Zone:"+start, "DTEND;TZID=Week Zone:"+end,
		"END:VEVENT",
	)
}

// A reading that runs out of its request's pool while listing a week-numbered
// zone leaves the shared cache answering every later request as a cold cache
// does, including for an onset that falls in the days of a period's first
// week that lie before the period: the 29 December 2025 onset puts 12:00 on
// 30 December at 11:00Z, whichever pool ran dry before.
func TestTimezoneOnsetsStarvedOnAWeekNumberedZoneAnswerAsAColdCacheDoes(t *testing.T) {
	early := ical.UnfoldLines(weekNumberedZoneObject("20210601T120000", "20210601T130000"))
	target := ical.UnfoldLines(weekNumberedZoneObject("20251230T120000", "20251230T130000"))
	const key, value = "DTSTART;TZID=Week Zone", "20251230T120000"
	want := time.Date(2025, 12, 30, 11, 0, 0, 0, time.UTC)
	if got, _ := ical.NewObjectTimes(target, ical.NewTimezoneOnsets(ical.MaxHeldOnsets), ical.NewRequestWork(nil, ical.ObjectWorkBudget)).ResolvePropertyTime(key, value); !got.Equal(want) {
		t.Fatalf("cold cache resolves %s:%s to %v, want %v", key, value, got, want)
	}

	starvedAny := false
	for units := 1; units < 2000; units++ {
		onsets := ical.NewTimezoneOnsets(ical.MaxHeldOnsets)
		starved := ical.NewRequestWork(nil, units)
		ical.NewObjectTimes(early, onsets, starved).ResolvePropertyTime(key, "20210601T120000")
		if !starved.Exhausted() {
			continue
		}
		starvedAny = true
		times := ical.NewObjectTimes(target, onsets, ical.NewRequestWork(nil, ical.ObjectWorkBudget))
		if got, _ := times.ResolvePropertyTime(key, value); !got.Equal(want) {
			t.Fatalf("after a reading starved on %d units, a funded reading resolves %s:%s to %v, want %v", units, key, value, got, want)
		}
		requireWithinBudget(t, onsets)
	}
	if !starvedAny {
		t.Fatal("no pool starved the early reading; the test no longer reaches the case")
	}
}

// The same through a calendar-query REPORT on a pool of its own: an earlier
// request starved on the zone does not make the event miss the hour it
// occupies.
func TestCalendarQueryAfterAStarvedWeekNumberedZoneReadingMatchesAsOnAColdCache(t *testing.T) {
	event := &store.Event{ID: 1, CalendarID: 1, UID: "week", ResourceName: "week", ETag: "e",
		RawICAL: weekNumberedZoneObject("20251230T120000", "20251230T130000")}
	body := queryHead + `<D:getetag/></D:prop><C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT">` +
		`<C:time-range start="20251230T110000Z" end="20251230T115900Z"/></C:comp-filter></C:comp-filter></C:filter></C:calendar-query>`
	matches := func() int {
		h := hostileRecurrenceServer()
		h.store.Events = &fakeEventRepo{ignoreFilter: true, events: map[string]*store.Event{"1:week": event}}
		rr, _ := reportOver(t, h, body)
		return len(decodeMultistatus(t, rr).Responses)
	}

	useTimezoneOnsets(t, ical.MaxHeldOnsets)
	if got := matches(); got != 1 {
		t.Fatalf("on a cold cache the query matches %d resources, want 1", got)
	}
	onsets := useTimezoneOnsets(t, ical.MaxHeldOnsets)
	starved := ical.NewRequestWork(nil, 63)
	ical.NewObjectTimes(ical.UnfoldLines(weekNumberedZoneObject("20210601T120000", "20210601T130000")), onsets, starved).
		ResolvePropertyTime("DTSTART;TZID=Week Zone", "20210601T120000")
	if !starved.Exhausted() {
		t.Fatal("the earlier reading was not starved; the test no longer reaches the case")
	}
	if got := matches(); got != 1 {
		t.Errorf("after a starved reading of the zone the query matches %d resources, want 1", got)
	}
}
