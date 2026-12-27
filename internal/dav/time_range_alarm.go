package dav

import (
	"strconv"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// alarmScanLead is how far outside the requested range an instance can start
// while still firing an alarm inside it, so the instance scan can be widened by
// it. Only a VALARM has any: a relative TRIGGER fires away from the occurrence
// it belongs to, RELATED=END anchors past the end of that occurrence, and every
// REPEAT carries it further still. The widest reading is taken here and the
// exact §9.9 condition judges each candidate afterwards.
//
// window is the longest an occurrence lasts. The nominal days of a TRIGGER and
// of a repeat are taken at their longest, since the anchor they are counted
// from may be on any clock.
func (m calendarTimeRangeMatcher) alarmScanLead(node *icalNode, window time.Duration) time.Duration {
	if node.name != "VALARM" {
		return 0
	}
	// Nothing storable lies outside the CALDAV:min-date-time to
	// CALDAV:max-date-time span, so a lead wider than that span cannot reach an
	// instance that exists. The cap is also what keeps the arithmetic honest: a
	// DURATION near the time.Duration ceiling, repeated, would otherwise wrap to
	// a negative lead and narrow the scan instead of widening it.
	minDate, maxDate := ical.DateLimits()
	limit := maxDate.Sub(minDate)

	lead := addScanLead(0, window, limit)
	if property, ok := node.first("TRIGGER"); ok {
		if trigger, ok := ical.ParseDuration(strings.TrimSpace(property.value)); ok {
			lead = addScanLead(lead, trigger.Longest(), limit)
		}
	}
	if repeat, every, ok := alarmRepeats(node); ok && repeat > 0 {
		longest := every.Longest()
		if longest >= limit/time.Duration(repeat) {
			return limit
		}
		lead = addScanLead(lead, time.Duration(repeat)*longest, limit)
	}
	return lead
}

// addScanLead sums two scan-widening durations, saturating at limit rather than
// wrapping past the time.Duration ceiling.
func addScanLead(lead, add, limit time.Duration) time.Duration {
	if add <= 0 || lead >= limit {
		return lead
	}
	if add >= limit || lead > limit-add {
		return limit
	}
	return lead + add
}

// alarmInTimeRange applies the §9.9 VALARM condition to every trigger the alarm
// fires, which is the initial one plus each REPEAT, one alarm DURATION after
// the firing before it.
func (m calendarTimeRangeMatcher) alarmInTimeRange(node, parent *icalNode, start, end time.Time, shift instantShift) bool {
	trigger, clock, ok := m.alarmTriggerTime(node, parent, shift)
	if !ok {
		return false
	}
	repeat, repeatEvery, ok := alarmRepeats(node)
	if !ok {
		return false
	}
	if repeatEvery.Days != 0 && clock != ical.UTCClock {
		return m.nominalFiringInTimeRange(trigger, repeat, repeatEvery, clock, start, end)
	}
	fires, ok := firstFiringFrom(trigger, repeat, repeatEvery.At24Hours(), start)
	return ok && end.After(fires)
}

// nominalFiringInTimeRange is alarmInTimeRange for an alarm whose repeats are
// nominal days apart on clock. A firing on a local time the zone skips moves
// every one after it, so each is placed from the one before. Each is charged to
// the request's pool, and running out of it is a match, as in
// anyInstanceMatches.
func (m calendarTimeRangeMatcher) nominalFiringInTimeRange(trigger time.Time, repeat int, every ical.Duration, clock ical.LocalClock, start, end time.Time) bool {
	longest := int64(every.LongestOn(clock) / time.Second)
	if (start.Unix()-trigger.Unix())/longest > int64(repeat) {
		return false
	}
	fires := trigger
	for index := 0; fires.Before(start); index++ {
		if index == repeat {
			return false
		}
		if !m.pool.Spend(1) {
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

// firstFiringFrom is the first instant at or after from that an alarm fires
// at, of its initial trigger and the repeat further times it fires, each every
// after the one before. ok is false when all of them come before from. It
// counts in whole seconds, the finest iCalendar writes: from can lie further
// from trigger than a time.Duration measures.
func firstFiringFrom(trigger time.Time, repeat int, every time.Duration, from time.Time) (time.Time, bool) {
	if !trigger.Before(from) {
		return trigger, true
	}
	if repeat == 0 {
		return time.Time{}, false
	}
	gap, interval := from.Unix()-trigger.Unix(), int64(every/time.Second)
	index := (gap-1)/interval + 1
	if index > int64(repeat) {
		return time.Time{}, false
	}
	return time.Unix(trigger.Unix()+index*interval, 0), true
}

// alarmRepeats is how many further times an alarm fires after its initial
// trigger, and how far apart. RFC 5545 §3.6.6 pairs REPEAT with DURATION, so
// one without the other fires once. ok is false for a REPEAT value that is no
// count at all, which is a malformed alarm rather than one that never fires.
func alarmRepeats(node *icalNode) (int, ical.Duration, bool) {
	repeat := 0
	if value := strings.TrimSpace(node.value("REPEAT")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 0 {
			return 0, ical.Duration{}, false
		}
		repeat = parsed
	}
	every, hasEvery := componentDuration(node, "DURATION")
	if repeat > 0 && (!hasEvery || every.Sign() <= 0) {
		repeat = 0
	}
	return repeat, every, true
}

// hasAbsoluteAlarmTrigger reports whether node is a VALARM whose TRIGGER names
// an instant outright rather than a duration relative to the enclosing
// component. RFC 5545 §3.8.6.3 admits both forms and the duration is the
// default, so the value itself is what distinguishes them.
func hasAbsoluteAlarmTrigger(node *icalNode) bool {
	if node.name != "VALARM" {
		return false
	}
	property, ok := node.first("TRIGGER")
	if !ok {
		return false
	}
	value := strings.TrimSpace(property.value)
	if _, ok := ical.ParseDuration(value); ok {
		return false
	}
	_, ok = parseICalDateForm(value)
	return ok
}

// alarmTriggerTime resolves TRIGGER in both RFC 5545 §3.8.6.3 forms: an
// absolute DATE-TIME, or a duration relative to the enclosing component's start
// or end, counted on the local clock of the property that places it. RELATED
// defaults to START. clock is the one the alarm's repeats are counted on in
// turn.
func (m calendarTimeRangeMatcher) alarmTriggerTime(node, parent *icalNode, shift instantShift) (trigger time.Time, clock ical.LocalClock, ok bool) {
	property, ok := node.first("TRIGGER")
	if !ok {
		return time.Time{}, nil, false
	}
	value := strings.TrimSpace(property.value)
	if duration, ok := ical.ParseDuration(value); ok {
		if parent == nil {
			return time.Time{}, nil, false
		}
		anchor, ok := m.alarmAnchor(parent, property, shift)
		if !ok {
			return time.Time{}, nil, false
		}
		clock := m.clock(anchor)
		return duration.After(anchor.instant, clock), clock, true
	}
	absolute, ok := m.dateValue(node, "TRIGGER", noShift)
	return absolute.instant, m.clock(absolute), ok
}

// alarmAnchor is what a relative trigger of an alarm of parent is counted from:
// the property that places the start or the end RELATED names, at that instant.
// An end no property states is counted from the DTSTART, whose clock it is on.
func (m calendarTimeRangeMatcher) alarmAnchor(parent *icalNode, trigger icalProperty, shift instantShift) (icalTimeValue, bool) {
	dtstart, hasStart := m.dateValue(parent, "DTSTART", shift)
	if !strings.EqualFold(strings.TrimSpace(trigger.parameters["RELATED"]), "END") {
		return dtstart, hasStart
	}
	if parent.name == "VEVENT" {
		if !hasStart {
			return icalTimeValue{}, false
		}
		if m.eventEnd(parent, dtstart, shift).UsableEnd() && !dtstart.isDate {
			return m.dateValue(parent, "DTEND", shift)
		}
		dtstart.instant = m.eventOccurrenceEnd(parent, dtstart, shift)
		return dtstart, true
	}
	for _, name := range []string{"DTEND", "DUE"} {
		if end, ok := m.dateValue(parent, name, shift); ok {
			return end, true
		}
	}
	if duration, ok := componentDuration(parent, "DURATION"); hasStart && ok {
		dtstart.instant = m.startPlusDuration(dtstart, duration)
	}
	return dtstart, hasStart
}
