package dav

import (
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// sharedTimezoneOnsets is the observance onset cache every VTIMEZONE the DAV
// layer reads goes through; tests swap it for a cache of their own.
var sharedTimezoneOnsets ical.ObservanceOnsets = ical.SharedTimezoneOnsets()

// icalTimeValue is one resolved date-valued property: the instant it names and
// whether it was written as a DATE, which several §9.9 rows switch on.
type icalTimeValue struct {
	instant time.Time
	isDate  bool
	// date is the date a DATE value names, as its UTC midnight; tzid the
	// zone its property names, which resolves it, or, for a value rewritten in
	// UTC (icalProperty.writtenTZID), the one it was written in.
	date time.Time
	tzid string
	// inUTC reports a DATE-TIME written in UTC, and rewritten one that
	// expansion rewrote in it.
	inUTC, rewritten bool
}

// calendarTimeRangeMatcher evaluates RFC 4791 §9.9 against one calendar object
// resource. It holds the resource octets so a recurring component's instance set
// can be expanded, the parsed root so a TZID can be resolved against the
// VTIMEZONE the resource ships, and the zone floating values fall back to.
//
// §9.9 is a per-component intersection test rather than one rule over a
// resource's start and end: each component type gets its own table and the
// tables disagree on which bound is inclusive. The section also leaves the
// semantic "not defined for any other calendar components and properties", so a
// time-range scoped anywhere else matches nothing here. The filter grammar
// refuses those names too, but this evaluator answers independently rather than
// trusting that, since it also runs over stored data the grammar never saw.
type calendarTimeRangeMatcher struct {
	// Copies made during the component walk share expansion failures and the
	// per-resource indexes, whose maps are filled on first use.
	expansionError *error
	indexes        *matcherIndexes
	raw            string
	root           *icalNode
	zone           floatingZone
	// pool, when set, is the request-wide recurrence and observance budget
	// every resource this matcher evaluates draws on in addition to its own
	// per-evaluation cap.
	pool *ical.RequestWork
}

// matcherIndexes holds what a matcher derives from its resource once and
// consults per instance. Each map is allocated on first use, so a resource that
// recurs through no override and names no zone pays for none of them.
type matcherIndexes struct {
	overrides map[recurrenceOverrideIndexKey]recurrenceOverrideIndex
	masters   map[*icalNode]map[string]*icalNode
	// series holds each recurrence set expanded over a range, with what the
	// expansion found of its RANGE=THISANDFUTURE overrides.
	series map[seriesRangeKey]*seriesExpansion
	// timings holds the timingComponent of each component describing the
	// instances of a recurrence set.
	timings map[*icalNode]*icalNode
	// observances is the definition the resource ships for each TZID asked
	// about, nil for one it ships none of. A matcher serves one request on
	// one goroutine, so it needs none of the locking the parsed tree's own
	// index takes.
	observances map[string]*ical.IndexedTimezoneObservances
	// skippedTimes holds the local times each clock an alarm repeats on skips.
	skippedTimes map[skippedTimesKey]skippedTimes
	// described holds up to maxHeldDescribedSeries recurrence sets, each
	// divided among the components describing its instances.
	described map[seriesRangeKey]*describedSeries
}

func newCalendarTimeRangeMatcher(raw string, root *icalNode, zone floatingZone) calendarTimeRangeMatcher {
	return calendarTimeRangeMatcher{
		raw: raw, root: root, zone: zone,
		expansionError: new(error),
		indexes:        &matcherIndexes{},
	}
}

// withPool returns m sharing every other field, with pool as the request-wide
// budget every resource it evaluates draws on besides its own per-evaluation
// cap, and the tree's zones are read on it as well. A copy made during the
// component walk carries it on unchanged. It is called before m's tree is
// first read.
func (m calendarTimeRangeMatcher) withPool(pool *ical.RequestWork) calendarTimeRangeMatcher {
	m.pool = pool
	if m.root != nil && pool != nil {
		m.root.drawOn(pool)
	}
	return m
}

// instantShift is the distance between two instants, carried as whole seconds
// and nanoseconds rather than as a time.Duration. RFC 5545 §3.3.4 admits any
// four-digit year, so a recurrence instance can lie further from its DTSTART
// than a time.Duration's ~292 years can measure, and a saturated shift would
// place the instance centuries from where it falls.
type instantShift struct {
	seconds     int64
	nanoseconds int64
}

// noShift reads a component at the dates it was written with.
var noShift = instantShift{}

// shiftBetween is the shift that moves from onto to.
func shiftBetween(from, to time.Time) instantShift {
	return instantShift{seconds: to.Unix() - from.Unix(), nanoseconds: int64(to.Nanosecond() - from.Nanosecond())}
}

// durationShift is a shift no longer than a time.Duration, such as the length
// of one occurrence.
func durationShift(d time.Duration) instantShift {
	return instantShift{seconds: int64(d / time.Second), nanoseconds: int64(d % time.Second)}
}

// apply moves t by the shift, keeping t's location.
func (s instantShift) apply(t time.Time) time.Time {
	if s == noShift {
		return t
	}
	return time.Unix(t.Unix()+s.seconds, int64(t.Nanosecond())+s.nanoseconds).In(t.Location())
}

func (s instantShift) plus(other instantShift) instantShift {
	return instantShift{seconds: s.seconds + other.seconds, nanoseconds: s.nanoseconds + other.nanoseconds}
}

// dateValue resolves one date-valued property of node, shifting it by shift so
// a generated recurrence instance can be tested against the master's property
// set. §9.9 requires the effective DTSTART, DTEND, DURATION and DUE of an
// instance to be inferred; the other date properties are metadata of the
// component as a whole and are read unshifted.
func (m calendarTimeRangeMatcher) dateValue(node *icalNode, name string, shift instantShift) (icalTimeValue, bool) {
	property, ok := node.first(name)
	if !ok {
		return icalTimeValue{}, false
	}
	value := strings.TrimSpace(property.value)
	form, ok := parseICalDateForm(value)
	if !ok {
		return icalTimeValue{}, false
	}
	tzid := strings.TrimSpace(property.parameters["TZID"])
	instant, ok := m.resolveInstant(tzid, value, form)
	if !ok {
		return icalTimeValue{}, false
	}
	resolved := icalTimeValue{instant: shift.apply(instant), isDate: form == icalDateOnly, tzid: tzid}
	if form == icalUTCDateTime {
		resolved.tzid, resolved.rewritten = property.writtenTZID, property.writtenTZID != ""
		resolved.inUTC = !resolved.rewritten
	}
	if resolved.isDate {
		resolved.date, _ = ical.DateOf(value)
		if shift != noShift {
			resolved.date = m.localDate(tzid, resolved.instant)
		}
	}
	return resolved, true
}

// seriesStartName names the property that places node and that its recurrence
// set is generated from: DTSTART, or DUE for a VTODO carrying only that, as
// ical's recurrence expansion reads one.
func seriesStartName(node *icalNode) string {
	if node.name == "VTODO" && node.count("DTSTART") == 0 && node.count("DUE") > 0 {
		return "DUE"
	}
	return "DTSTART"
}

// seriesStart is the date value of the property seriesStartName names.
func (m calendarTimeRangeMatcher) seriesStart(node *icalNode, shift instantShift) (icalTimeValue, bool) {
	return m.dateValue(node, seriesStartName(node), shift)
}

// dateMidnight is the instant date begins where value, a DATE, is read: the
// midnight a DATE naming date resolves to in the zone value's TZID names, else
// the matcher's, as RFC 4791 §9.9 places one. An all-day occurrence spans the
// dates from its own to the one its length counts on, each placed here,
// however many hours they hold -- 23 or 25 where the zone changes offset, none
// for a date it skips -- and wherever the zone's day begins on a date whose
// clocks change at midnight.
func (m calendarTimeRangeMatcher) dateMidnight(value icalTimeValue, date time.Time) time.Time {
	return m.LocalClock(value.tzid).Instant(date)
}

// localDate is the date instant falls on, as its UTC midnight, on the clock of
// the zone tzid names.
func (m calendarTimeRangeMatcher) localDate(tzid string, instant time.Time) time.Time {
	return ical.CivilDate(m.LocalClock(tzid).WallClock(instant))
}

// clock is the local clock value is written on: UTC's for one written in UTC,
// else that of the zone its property names.
func (m calendarTimeRangeMatcher) clock(value icalTimeValue) ical.LocalClock {
	if value.inUTC {
		return ical.UTCClock
	}
	return m.LocalClock(value.tzid)
}

var _ ical.LocalClockResolver = calendarTimeRangeMatcher{}

// LocalClock is the clock of the zone resolveInstant reads the TZID tzid
// through -- the definition the resource ships, else the host's -- and of the
// matcher's zone for an empty tzid or one neither defines. A recurrence
// expansion places the days of an all-day series, dates its slots and counts
// nominal days on it.
func (m calendarTimeRangeMatcher) LocalClock(tzid string) ical.LocalClock {
	tzid = strings.TrimSpace(tzid)
	if tzid == "" {
		if m.zone.readsUTC() {
			return ical.UTCClock
		}
		return zoneClock{floating: m.zone}
	}
	observances := m.timezoneObservances(tzid)
	if observances == nil && ical.UTCName(tzid) {
		return ical.UTCClock
	}
	return zoneClock{tzid: tzid, observances: observances, floating: m.zone}
}

// zoneClock is the clock of the zone tzid names: that of observances, the
// definition a resource ships for it, else of the host's zone of that name,
// else of floating, the zone floating values are read in, which an empty tzid
// names outright.
type zoneClock struct {
	tzid        string
	observances *ical.IndexedTimezoneObservances
	floating    floatingZone
}

func (c zoneClock) Instant(wall time.Time) time.Time {
	if c.tzid != "" {
		if instant, ok := zonedWallInstant(c.observances, c.tzid, wall); ok {
			return instant
		}
	}
	return c.floating.resolveWall(wall)
}

func (c zoneClock) WallClock(instant time.Time) time.Time {
	if c.tzid != "" {
		if offset, ok := observanceOffsetAtInstant(c.observances, instant); ok {
			return instant.Add(offset).UTC()
		}
		if loc, ok := ical.HostLocation(c.tzid); ok {
			return ical.WallFields(instant.In(loc))
		}
	}
	return ical.WallFields(c.floating.wallClock(instant))
}

// gaps lists where c skips local times, from the definition Instant reads,
// per ical.LocalTimeGapLister.
func (c zoneClock) gaps(after, through time.Time) ([]ical.LocalTimeGap, bool) {
	if c.tzid != "" {
		if c.observances != nil {
			return c.observances.Gaps(after, through, sharedTimezoneOnsets)
		}
		if _, ok := ical.HostLocation(c.tzid); ok {
			return ical.PropertyTimeResolver(nil).LocalTimeGaps(c.tzid, after, through)
		}
	}
	if c.floating.observances != nil {
		return c.floating.observances.Gaps(after, through, sharedTimezoneOnsets)
	}
	if c.floating.loc != nil {
		return ical.PropertyTimeResolver(nil).LocalTimeGaps(c.floating.loc.String(), after, through)
	}
	return nil, true
}

// offsets lists the UTC offsets c keeps from from through through, from the
// definition Instant reads, per ical.IndexedTimezoneObservances.Offsets.
func (c zoneClock) offsets(from, through time.Time) ([]ical.ZoneOffset, bool) {
	if c.tzid != "" {
		if c.observances != nil {
			return c.observances.Offsets(from, through, sharedTimezoneOnsets)
		}
		if loc, ok := ical.HostLocation(c.tzid); ok {
			return ical.HostOffsets(loc, from, through), true
		}
	}
	if c.floating.observances != nil {
		return c.floating.observances.Offsets(from, through, sharedTimezoneOnsets)
	}
	if c.floating.loc != nil {
		return ical.HostOffsets(c.floating.loc, from, through), true
	}
	return nil, true
}

func (m calendarTimeRangeMatcher) resolveInstant(tzid, value string, form icalDateForm) (time.Time, bool) {
	if form == icalUTCDateTime {
		parsed, err := ical.ParseDateTime(value)
		return parsed, err == nil
	}
	if tzid = strings.TrimSpace(tzid); tzid != "" {
		// RFC 4791 §4.1 requires the resource to carry a VTIMEZONE for every
		// TZID it uses, so that definition is authoritative over the host's,
		// unless the server generated it from the host's
		// (hostGeneratedTimezone).
		if wall, err := ical.ParseDateTime(value); err == nil {
			if instant, ok := zonedWallInstant(m.timezoneObservances(tzid), tzid, wall); ok {
				return instant, true
			}
		}
	}
	return m.zone.resolve(value)
}

// timezoneObservances is the definition the resource ships for tzid, read once
// per resource however many of its values name it, or nil when it ships none
// that can be read.
func (m calendarTimeRangeMatcher) timezoneObservances(tzid string) *ical.IndexedTimezoneObservances {
	if m.indexes == nil {
		observances, _ := submittedTimezoneObservances(m.root, tzid)
		return observances
	}
	if observances, read := m.indexes.observances[tzid]; read {
		return observances
	}
	observances, _ := submittedTimezoneObservances(m.root, tzid)
	if m.indexes.observances == nil {
		m.indexes.observances = make(map[string]*ical.IndexedTimezoneObservances)
	}
	m.indexes.observances[tzid] = observances
	return observances
}

// The matcher is the ical.RecurrenceTimeResolver its recurrence expansions read
// their dates through, so one zone answers for the whole recurrence set.
var _ ical.RecurrenceTimeResolver = calendarTimeRangeMatcher{}

// ResolvePropertyTime answers one date-valued content line for the recurrence
// expansion, which reaches EXDATE, RDATE, RECURRENCE-ID and a floating UNTIL --
// the dates a component's DTSTART has to agree with. Handing the expansion this
// rather than letting it read them itself is what keeps one zone answering for
// the whole recurrence set.
func (m calendarTimeRangeMatcher) ResolvePropertyTime(keyPart, value string) (time.Time, bool) {
	value = strings.TrimSpace(value)
	form, ok := parseICalDateForm(value)
	if !ok {
		return time.Time{}, false
	}
	tzid, _ := ical.PropertyParam(keyPart, "TZID")
	return m.resolveInstant(tzid, value, form)
}

// LocalTimeExists reports whether wall is a local time the zone tzid names has.
// It asks the definition resolveInstant reads the TZID through, in the same
// order: the VTIMEZONE the resource ships, else the host's zone of that name. A
// gap the shipped definition cannot be followed to is not assumed: the wall
// clock is reported to exist. A TZID neither defines is read in the RFC 4791
// §7.3 zone, which is no zone the object defines, so it skips nothing.
func (m calendarTimeRangeMatcher) LocalTimeExists(tzid string, wall time.Time) bool {
	tzid = strings.TrimSpace(tzid)
	if observances := m.timezoneObservances(tzid); observances != nil {
		skipped, known := observances.Skips(wall, sharedTimezoneOnsets)
		return !known || !skipped
	}
	if loc, ok := ical.HostLocation(tzid); ok {
		return ical.WallClockExists(loc, wall)
	}
	return true
}

var _ ical.LocalTimeGapLister = calendarTimeRangeMatcher{}

// LocalTimeGaps lists where the zone tzid names skips local times, from the
// definition LocalTimeExists answers from.
func (m calendarTimeRangeMatcher) LocalTimeGaps(tzid string, after, through time.Time) ([]ical.LocalTimeGap, bool) {
	tzid = strings.TrimSpace(tzid)
	observances := m.timezoneObservances(tzid)
	if observances == nil {
		return ical.PropertyTimeResolver(nil).LocalTimeGaps(tzid, after, through)
	}
	return observances.Gaps(after, through, sharedTimezoneOnsets)
}

func componentDuration(node *icalNode, name string) (ical.Duration, bool) {
	property, ok := node.first(name)
	if !ok {
		return ical.Duration{}, false
	}
	return ical.ParseDuration(property.value)
}

// componentSetInTimeRange reports whether the component intersects
// [start, end). §9.9 requires every recurrence instance to be considered and
// makes one match enough.
func (m calendarTimeRangeMatcher) componentSetInTimeRange(node, parent *icalNode, start, end time.Time) bool {
	if hasAbsoluteAlarmTrigger(node) {
		// RFC 5545 §3.8.6.3: an absolute TRIGGER names a fixed instant, so it
		// fires once however often the enclosing component recurs. Every
		// instance would answer identically, and an instance scan that reaches
		// none of them must not suppress a trigger that does fall in the range.
		return m.alarmInTimeRange(node, parent, start, end, noShift)
	}
	master := m.recurrenceMaster(node, parent)
	return m.anyInstanceMatches(node, master, start, end, func(instance recurrenceInstance) bool {
		if master == nil {
			return m.componentInTimeRange(node, parent, start, end, instance.shift)
		}
		occurrence := instanceTiming(m, m.root, master, instance)
		if node == master {
			return m.componentInTimeRange(occurrence, parent, start, end, noShift)
		}
		return m.componentInTimeRange(node, occurrence, start, end, noShift)
	})
}

// recurrenceMaster is the component whose recurrence set governs node: node
// itself when it carries a pattern, and the component enclosing it otherwise,
// since a VALARM defines no pattern of its own but fires once per instance of
// the VEVENT or VTODO holding it. nil means nothing here recurs.
func (m calendarTimeRangeMatcher) recurrenceMaster(node, parent *icalNode) *icalNode {
	if m.hasRecurrenceSet(node) {
		return node
	}
	if parent != nil && m.hasRecurrenceSet(parent) {
		return parent
	}
	return nil
}
