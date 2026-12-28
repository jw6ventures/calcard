package dav

import (
	"slices"
	"sort"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// firingWorkUnits is what placing one firing on a local clock is charged to the
// request's pool, and gapsPerUnit how many skipped local times one unit
// compares a repeating alarm with. Both cost about what the units an evaluation
// spends on candidates do.
const (
	firingWorkUnits = 50
	gapsPerUnit     = 8
)

// daySeconds is the length of a day on a wall clock. Wall clocks are counted
// in Unix seconds here: they can lie further apart than a time.Duration
// measures.
const daySeconds = 24 * 60 * 60

// jumpMarginSeconds is how far before the range, on the local clock, a jump
// stops. No two UTC offsets differ by more, so what it jumps over comes before
// the range whichever offsets are in force.
const jumpMarginSeconds = 2 * daySeconds

// nominalFiringInTimeRange is alarmInTimeRange for an alarm whose repeats are
// nominal days apart on clock. Firings short of the range are jumped over where
// they can be and otherwise placed one by one, each from the one before. That
// is charged to the request's pool, and running out of it is a match, as in
// anyInstanceMatches.
func (m calendarTimeRangeMatcher) nominalFiringInTimeRange(trigger time.Time, repeat int, every ical.Duration, clock ical.LocalClock, start, end time.Time) bool {
	longest := int64(every.LongestOn(clock) / time.Second)
	if (start.Unix()-trigger.Unix())/longest > int64(repeat) {
		return false
	}
	fires, left := trigger, int64(repeat)
	if every.Time == 0 {
		var ok bool
		if fires, left, ok = m.jumpNearRange(trigger, left, int64(every.Days)*daySeconds, clock, start); !ok {
			return true
		}
	}
	for ; fires.Before(start); left-- {
		if left == 0 {
			return false
		}
		if !m.pool.Spend(firingWorkUnits) {
			return true
		}
		next := every.After(fires, clock)
		if !next.After(fires) {
			// Only a definition whose clocks turn back by the whole interval
			// has none later, and its alarm never gets past this one.
			return false
		}
		fires = next
	}
	return end.After(fires)
}

// jumpNearRange is a firing at most a few before the first to reach start, of
// an alarm firing at trigger and repeat times more, each interval seconds of
// whole days after the one before on clock, and how many follow it. Such an
// alarm keeps its time of day until a firing lands on a local time the zone
// skips, which moves that one and so every one after it; only those are placed
// on the way. It is trigger itself where the skipped times cannot be listed,
// and ok is false when the request's pool runs out.
func (m calendarTimeRangeMatcher) jumpNearRange(trigger time.Time, repeat, interval int64, clock ical.LocalClock, start time.Time) (fires time.Time, left int64, ok bool) {
	through := clock.WallClock(start).Unix() - jumpMarginSeconds
	wall := clock.WallClock(trigger).Unix()
	if repeat == 0 || wall+interval > through {
		return trigger, repeat, true
	}
	gaps, listed := m.skippedLocalTimes(clock, through)
	if !listed {
		return trigger, repeat, true
	}
	gaps = gaps[sort.Search(len(gaps), func(i int) bool { return gaps[i].Start.Unix() > wall }):]
	if !m.pool.Spend(1 + len(gaps)/gapsPerUnit) {
		return time.Time{}, 0, false
	}

	fires, left = trigger, repeat
	for _, gap := range gaps {
		gapStart := gap.Start.Unix()
		steps := max(1, (gapStart-wall+interval-1)/interval)
		landing := wall + steps*interval
		if landing > through || steps > left {
			break
		}
		if landing >= gapStart+int64(gap.Length/time.Second) {
			continue
		}
		if !m.pool.Spend(firingWorkUnits) {
			return time.Time{}, 0, false
		}
		fires, left = clock.Instant(time.Unix(landing, 0).UTC()), left-steps
		wall = clock.WallClock(fires).Unix()
	}
	if steps := min((through-wall)/interval, left); steps > 0 {
		fires, left = clock.Instant(time.Unix(wall+steps*interval, 0).UTC()), left-steps
	}
	return fires, left, true
}

// skippedTimesKey is a clock and the wall clock, in Unix seconds, its skipped
// local times are listed up to.
type skippedTimesKey struct {
	clock   ical.LocalClock
	through int64
}

// skippedTimes is a listing skippedLocalTimes made. ok is false when the
// clock's definition cannot be followed that far.
type skippedTimes struct {
	gaps []ical.LocalTimeGap
	ok   bool
}

// skippedLocalTimes lists the local times clock skips up to the wall clock
// through, in order. Every instance of a series asks for the same ones, so they
// are listed once.
func (m calendarTimeRangeMatcher) skippedLocalTimes(clock ical.LocalClock, through int64) ([]ical.LocalTimeGap, bool) {
	zone, ok := clock.(zoneClock)
	if !ok {
		return nil, false
	}
	key := skippedTimesKey{clock: zone, through: through}
	if m.indexes != nil {
		if listing, listed := m.indexes.skippedTimes[key]; listed {
			return listing.gaps, listing.ok
		}
	}
	earliest, _ := ical.DateLimits()
	gaps, ok := zone.gaps(earliest.Add(-jumpMarginSeconds*time.Second), time.Unix(through, 0).UTC())
	slices.SortFunc(gaps, func(a, b ical.LocalTimeGap) int { return a.Start.Compare(b.Start) })
	if m.indexes != nil {
		if m.indexes.skippedTimes == nil {
			m.indexes.skippedTimes = make(map[skippedTimesKey]skippedTimes)
		}
		m.indexes.skippedTimes[key] = skippedTimes{gaps: gaps, ok: ok}
	}
	return gaps, ok
}
