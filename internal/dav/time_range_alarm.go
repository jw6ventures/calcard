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
			if trigger < 0 {
				trigger = -trigger
			}
			lead = addScanLead(lead, trigger, limit)
		}
	}
	if repeat, every, ok := alarmRepeats(node); ok && repeat > 0 && every > 0 {
		if every >= limit/time.Duration(repeat) {
			return limit
		}
		lead = addScanLead(lead, time.Duration(repeat)*every, limit)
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
// fires, which is the initial one plus each REPEAT.
func (m calendarTimeRangeMatcher) alarmInTimeRange(node, parent *icalNode, start, end time.Time, shift instantShift) bool {
	trigger, ok := m.alarmTriggerTime(node, parent, shift)
	if !ok {
		return false
	}
	repeat, repeatEvery, ok := alarmRepeats(node)
	if !ok {
		return false
	}
	fires, ok := firstFiringFrom(trigger, repeat, repeatEvery, start)
	return ok && end.After(fires)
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
func alarmRepeats(node *icalNode) (int, time.Duration, bool) {
	repeat := 0
	if value := strings.TrimSpace(node.value("REPEAT")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 0 {
			return 0, 0, false
		}
		repeat = parsed
	}
	every, hasEvery := componentDuration(node, "DURATION")
	// Whole seconds are the finest a DURATION writes, so a shorter interval is
	// one ical.ParseDuration overflowed on, and says no more than none does.
	if repeat > 0 && (!hasEvery || every < time.Second) {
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
// or end. RELATED defaults to START.
func (m calendarTimeRangeMatcher) alarmTriggerTime(node, parent *icalNode, shift instantShift) (time.Time, bool) {
	property, ok := node.first("TRIGGER")
	if !ok {
		return time.Time{}, false
	}
	value := strings.TrimSpace(property.value)
	if duration, ok := ical.ParseDuration(value); ok {
		if parent == nil {
			return time.Time{}, false
		}
		anchor, ok := m.alarmAnchor(parent, property, shift)
		if !ok {
			return time.Time{}, false
		}
		return anchor.Add(duration), true
	}
	form, ok := parseICalDateForm(value)
	if !ok {
		return time.Time{}, false
	}
	return m.resolveInstant(property.parameters["TZID"], value, form)
}

func (m calendarTimeRangeMatcher) alarmAnchor(parent *icalNode, trigger icalProperty, shift instantShift) (time.Time, bool) {
	if !strings.EqualFold(strings.TrimSpace(trigger.parameters["RELATED"]), "END") {
		dtstart, ok := m.dateValue(parent, "DTSTART", shift)
		return dtstart.instant, ok
	}
	if parent.name == "VEVENT" {
		dtstart, ok := m.dateValue(parent, "DTSTART", shift)
		if !ok {
			return time.Time{}, false
		}
		return m.eventOccurrenceEnd(parent, dtstart, shift), true
	}
	if dtend, ok := m.dateValue(parent, "DTEND", shift); ok {
		return dtend.instant, true
	}
	if due, ok := m.dateValue(parent, "DUE", shift); ok {
		return due.instant, true
	}
	dtstart, ok := m.dateValue(parent, "DTSTART", shift)
	if !ok {
		return time.Time{}, false
	}
	if duration, ok := componentDuration(parent, "DURATION"); ok {
		return m.startPlusDuration(dtstart, duration), true
	}
	return dtstart.instant, true
}
