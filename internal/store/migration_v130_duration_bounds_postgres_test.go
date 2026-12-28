package store

import (
	"strings"
	"testing"
	"time"
)

// newYorkDailySeries is a daily New York series whose last instance, by its
// UNTIL, starts at noon the day before the clocks go back. Its DURATION of a
// day ends that instance at noon the next day, 25 hours later.
func newYorkDailySeries(uid string) string {
	return boundsObject(uid, []string{"VEVENT", "DTSTART;TZID=America/New_York:20261001T120000", "DURATION:P1D", "RRULE:FREQ=DAILY;UNTIL=20261031T160000Z"})
}

// inTheGainedHour lists the objects of calendarID a range over the last half
// hour of that instance finds, which every reading of a day as 24 hours has
// ended before.
func inTheGainedHour(t *testing.T, repo EventRepository, calendarID int64) map[string]bool {
	t.Helper()
	start, end := time.Date(2026, 11, 1, 16, 30, 0, 0, time.UTC), time.Date(2026, 11, 1, 17, 0, 0, 0, time.UTC)
	events, err := repo.ListForCalendarFiltered(t.Context(), calendarID, EventFilter{Start: &start, End: &end})
	if err != nil {
		t.Fatalf("ListForCalendarFiltered: %v", err)
	}
	found := map[string]bool{}
	for _, event := range events {
		found[event.UID] = true
	}
	return found
}

// A write bounds a series by where the days of its DURATION end on the series'
// clock, so a range over the hour a clock change adds finds it.
func TestPostgres_WriteBoundsASeriesByTheLocalEndOfItsDuration(t *testing.T) {
	pool := newV119ReleasePool(t)
	applyV120Migration(t, pool)
	applyV130Migration(t, pool)
	calendarID := seedRepairCalendar(t, pool, "subject-duration-write")
	events := New(pool).Events
	if _, err := events.Upsert(t.Context(), Event{CalendarID: calendarID, UID: "daily", ResourceName: "daily", RawICAL: newYorkDailySeries("daily"), ETag: "etag"}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	if !inTheGainedHour(t, events, calendarID)["daily"] {
		t.Error("a range over the last half hour of the last instance does not find the series")
	}
}

// Rows bounded by a release reading a day as 24 hours are bounded a day later
// by the upgrade, wherever in the object the DURATION is and however its name
// is written, unless their end is open already. A run on rows a release
// candidate or an earlier run bounded widens them again and never narrows
// them, and one whose object writes no DURATION is left alone.
func TestPostgres_V130MigrationMovesTheEndOfDurationSeriesADayLater(t *testing.T) {
	pool := newV119ReleasePool(t)
	applyV120Migration(t, pool)
	calendarID := seedRepairCalendar(t, pool, "subject-duration-bounds")

	const start, until = "2026-10-01T16:00:00Z", "2026-11-01T16:00:00Z"
	series := []string{"VEVENT", "DTSTART;TZID=America/New_York:20261001T120000", "DTEND;TZID=America/New_York:20261001T130000", "RRULE:FREQ=DAILY;COUNT=20"}
	override := []string{"VEVENT", "RECURRENCE-ID;TZID=America/New_York:20261010T120000", "DTSTART;TZID=America/New_York:20261031T120000", "DURATION:P1D"}
	cases := []struct {
		uid, body, until string
		widened          bool
	}{
		{"master", newYorkDailySeries("master"), until, true},
		{"override", boundsObject("override", series, override), until, true},
		{"folded", strings.Replace(newYorkDailySeries("folded"), "DURATION", "DURA\r\n TION", 1), until, true},
		{"lowercase", strings.Replace(newYorkDailySeries("lowercase"), "DURATION", "duration", 1), until, true},
		{"ends-by-dtend", boundsObject("ends-by-dtend", series), until, false},
		{"open", newYorkDailySeries("open"), sentinelUntil, false},
		{"near-the-sentinel", newYorkDailySeries("near-the-sentinel"), "9999-12-31T12:00:00Z", true},
	}
	for _, c := range cases {
		seedBoundsCase(t, pool, calendarID, boundsCase{uid: c.uid, body: c.body, storedStart: start, storedEnd: c.until})
	}
	seedBoundsCase(t, pool, calendarID, boundsCase{uid: "one-off", body: boundsObject("one-off", []string{"VEVENT", "DTSTART:20261031T160000Z", "DURATION:P1D"})})

	events := New(pool).Events
	if found := inTheGainedHour(t, events, calendarID); found["master"] || found["override"] {
		t.Fatalf("the stored bounds already reach the gained hour, so the upgrade has nothing to repair: %v", found)
	}
	before := storedBounds(t, pool)
	for run := 1; run <= 2; run++ {
		applyV130Migration(t, pool)
		after := storedBounds(t, pool)
		for _, c := range cases {
			want := before[c.uid]
			if c.widened {
				end, err := time.Parse(time.RFC3339, want[1])
				if err != nil {
					t.Fatal(err)
				}
				want[1] = min(end.Add(24*time.Hour).Format(time.RFC3339), sentinelUntil)
			}
			if c.uid == "near-the-sentinel" {
				want[1] = sentinelUntil
			}
			if after[c.uid] != want {
				t.Errorf("run %d: %s bounds and last_modified = %v, want %v", run, c.uid, after[c.uid], want)
			}
		}
		if after["one-off"] != before["one-off"] {
			t.Errorf("run %d: the one-off changed from %v to %v", run, before["one-off"], after["one-off"])
		}
		if found := inTheGainedHour(t, events, calendarID); !found["master"] || !found["override"] {
			t.Errorf("run %d: a range over the gained hour finds %v, want master and override", run, found)
		}
		before = after
	}
}
