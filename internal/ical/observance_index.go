package ical

import (
	"slices"
	"sort"
	"sync"
	"time"
)

// IndexedTimezoneObservances is a definition read for many lookups. It answers
// OffsetAtWall and OffsetAtInstant exactly as TimezoneObservances does, but
// sorts the onsets the observances state outright -- each DTSTART and RDATE --
// once per scale, so a lookup searches them rather than reading every
// observance. The onsets an RRULE generates are asked of the rule, through the
// ObservanceOnsets the caller passes, as TimezoneObservances asks them, and a
// rule no listing answers is walked on the ObservanceWork of the reading the
// definition belongs to. It is safe for concurrent use.
type IndexedTimezoneObservances struct {
	TimezoneObservances

	work          *ObservanceWork
	wall, instant observanceScale
}

// IndexTimezoneObservances prepares observances, read from one object, for
// many lookups whose walks draw on work, the budget of that object's reading.
// With a nil work each walk has a budget of its own.
func IndexTimezoneObservances(observances TimezoneObservances, work *ObservanceWork) *IndexedTimezoneObservances {
	return &IndexedTimezoneObservances{TimezoneObservances: observances, work: work}
}

// OffsetAtWall is TimezoneObservances.OffsetAtWall. A nil definition reads no
// wall clock.
func (x *IndexedTimezoneObservances) OffsetAtWall(wall time.Time, onsets ObservanceOnsets) (time.Duration, bool) {
	if x == nil {
		return 0, false
	}
	return x.wall.offsetBefore(x.TimezoneObservances, wall, wallScaleShift, onsets, x.work)
}

// OffsetAtInstant is TimezoneObservances.OffsetAtInstant. A nil definition
// reads no instant.
func (x *IndexedTimezoneObservances) OffsetAtInstant(instant time.Time, onsets ObservanceOnsets) (time.Duration, bool) {
	if x == nil {
		return 0, false
	}
	return x.instant.offsetBefore(x.TimezoneObservances, instant, instantScaleShift, onsets, x.work)
}

// Gaps is TimezoneObservances.Gaps. A nil definition lists none.
func (x *IndexedTimezoneObservances) Gaps(after, through time.Time, onsets ObservanceOnsets) (gaps []LocalTimeGap, ok bool) {
	if x == nil {
		return nil, false
	}
	return x.TimezoneObservances.gaps(after, through, onsets, x.work)
}

// Skips is TimezoneObservances.Skips. A nil definition skips nothing it can
// tell of.
func (x *IndexedTimezoneObservances) Skips(wall time.Time, onsets ObservanceOnsets) (skipped, known bool) {
	if x == nil {
		return false, false
	}
	return x.TimezoneObservances.skips(wall, onsets, x.work)
}

// Offsets lists the offsets the definition keeps from from through through, as
// OffsetAtInstant reads them: the one in force at from, then one for each
// transition after from and at or before through that changes it, in order. ok
// is false for a nil definition, or when its rules cannot be followed that far.
func (x *IndexedTimezoneObservances) Offsets(from, through time.Time, onsets ObservanceOnsets) (offsets []ZoneOffset, ok bool) {
	initial, ok := x.OffsetAtInstant(from, onsets)
	if !ok {
		return nil, false
	}
	var transitions []ZoneOffset
	for _, observance := range x.TimezoneObservances {
		// Onsets are wall clocks in the offset the observance leaves.
		add := func(onset time.Time) {
			if at := onset.Add(-observance.OffsetFrom); at.After(from) && !at.After(through) {
				transitions = append(transitions, ZoneOffset{From: at, Offset: observance.OffsetTo})
			}
		}
		add(observance.Start)
		for _, onset := range observance.RDates {
			add(onset)
		}
		for _, rule := range observance.RRules {
			ruleOnsets, ok := startsBetween(onsets, x.work, observance.Start, rule, from.Add(observance.OffsetFrom), through.Add(observance.OffsetFrom))
			if !ok {
				return nil, false
			}
			for _, onset := range ruleOnsets {
				add(onset)
			}
		}
	}
	// Of transitions at one instant the first observance's governs, as
	// OffsetAtInstant reads them.
	slices.SortStableFunc(transitions, func(a, b ZoneOffset) int { return a.From.Compare(b.From) })
	offsets = []ZoneOffset{{From: from, Offset: initial}}
	for i, transition := range transitions {
		if i > 0 && transition.From.Equal(transitions[i-1].From) {
			continue
		}
		if transition.Offset != offsets[len(offsets)-1].Offset {
			offsets = append(offsets, transition)
		}
	}
	return offsets, true
}

// HostOffsets lists the offsets loc, a zone HostLocation returned, keeps from
// from through through, as IndexedTimezoneObservances.Offsets does a
// definition's.
func HostOffsets(loc *time.Location, from, through time.Time) []ZoneOffset {
	_, initial := from.In(loc).Zone()
	offsets := []ZoneOffset{{From: from, Offset: time.Duration(initial) * time.Second}}
	for _, transition := range hostTransitions(loc, from, through) {
		if transition.at.After(from) && transition.to != transition.from {
			offsets = append(offsets, ZoneOffset{From: transition.at, Offset: time.Duration(transition.to) * time.Second})
		}
	}
	return offsets
}

// observanceScale is the onsets of a definition placed on the scale one kind
// of lookup measures its bound on, listed on first use.
//
// TimezoneObservances.offsetBefore reads the transitions in the order the
// observances list them -- each one's DTSTART, its RDATEs, then its RRULEs --
// and keeps the latest at or before the bound, the first read of several at
// one instant. Each transition carries its place in that order, so the stated
// ones can be sorted by instant and the first of a tie still found.
type observanceScale struct {
	once sync.Once
	// indexed is false when the scale cannot be searched with the same
	// result the scan gives, and every lookup scans.
	indexed bool
	// stated holds the DTSTART and RDATE transitions in ascending instant,
	// the first read of a tie last, so the last one at or before a bound is
	// the one the scan keeps.
	stated []indexedTransition
	// rules holds each RRULE in the order the scan reads them.
	rules []indexedRule
	// earliest is the first transition of the earliest observance, whose
	// TZOFFSETFROM answers a bound before every transition.
	earliest           time.Time
	earliestOffsetFrom time.Duration
}

type indexedTransition struct {
	at       time.Time
	order    int
	offsetTo time.Duration
}

type indexedRule struct {
	start    time.Time
	rrule    string
	shift    time.Duration
	order    int
	offsetTo time.Duration
}

func wallScaleShift(observance TimezoneObservance) time.Duration {
	return max(0, observance.OffsetTo-observance.OffsetFrom)
}

func instantScaleShift(observance TimezoneObservance) time.Duration {
	return -observance.OffsetFrom
}

func (s *observanceScale) build(observances TimezoneObservances, shift func(TimezoneObservance) time.Duration) {
	// The scan takes a transition at the zero time for no transition at
	// all, which no ordering by instant reproduces, so a definition placing
	// one there is scanned.
	s.indexed = true
	order := 0
	for _, observance := range observances {
		toScale := shift(observance)
		first := observance.Start.Add(toScale)
		if s.earliest.IsZero() || first.Before(s.earliest) {
			s.earliest, s.earliestOffsetFrom = first, observance.OffsetFrom
		}
		state := func(onset time.Time) {
			at := onset.Add(toScale)
			if at.IsZero() {
				s.indexed = false
			}
			s.stated = append(s.stated, indexedTransition{at: at, order: order, offsetTo: observance.OffsetTo})
			order++
		}
		state(observance.Start)
		for _, onset := range observance.RDates {
			state(onset)
		}
		for _, rule := range observance.RRules {
			// A rule's onsets are its DTSTART and those after it, so they
			// reach the zero time only from a DTSTART at or before it.
			if !first.After(time.Time{}) {
				s.indexed = false
			}
			s.rules = append(s.rules, indexedRule{start: observance.Start, rrule: rule, shift: toScale, order: order, offsetTo: observance.OffsetTo})
			order++
		}
	}
	slices.SortFunc(s.stated, func(a, b indexedTransition) int {
		if c := a.at.Compare(b.at); c != 0 {
			return c
		}
		return b.order - a.order
	})
}

func (s *observanceScale) offsetBefore(observances TimezoneObservances, bound time.Time, shift func(TimezoneObservance) time.Duration, onsets ObservanceOnsets, work *ObservanceWork) (time.Duration, bool) {
	s.once.Do(func() { s.build(observances, shift) })
	if !s.indexed {
		return observances.offsetBefore(bound, shift, onsets, work)
	}
	var latest indexedTransition
	found := false
	if after := sort.Search(len(s.stated), func(i int) bool { return s.stated[i].at.After(bound) }); after > 0 {
		latest, found = s.stated[after-1], true
	}
	for _, rule := range s.rules {
		onset, generated, complete := latestOnset(onsets, work, rule.start, bound.Add(-rule.shift), rule.rrule)
		if !complete {
			return 0, false
		}
		if !generated {
			continue
		}
		at := onset.Add(rule.shift)
		if at.After(bound) {
			continue
		}
		if !found || at.After(latest.at) || (at.Equal(latest.at) && rule.order < latest.order) {
			latest, found = indexedTransition{at: at, order: rule.order, offsetTo: rule.offsetTo}, true
		}
	}
	if found {
		return latest.offsetTo, true
	}
	if !s.earliest.IsZero() {
		return s.earliestOffsetFrom, true
	}
	return 0, false
}
