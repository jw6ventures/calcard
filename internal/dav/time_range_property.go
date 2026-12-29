package dav

import (
	"strings"
	"time"
)

// recurrenceShiftedProperties are the date-valued properties §9.9 requires a
// server to infer an effective value for on each recurrence instance. The rest
// of the properties its table names describe the component as a whole and read
// the same for every instance of it.
var recurrenceShiftedProperties = nameSet("DTSTART", "DTEND", "DUE")

// propertyInTimeRange applies the §9.9 property-level overlap. The seven
// properties it names are the only ones the test is defined for; a time-range
// on any other property matches nothing. node holds the property and parent
// holds node, which together say whose recurrence set the value moves with.
func (m calendarTimeRangeMatcher) propertyInTimeRange(property icalProperty, node, parent *icalNode, start, end time.Time) bool {
	if !calendarTimeRangeProperties.contains(property.name) {
		return false
	}
	value := strings.TrimSpace(property.value)
	form, ok := parseICalDateForm(value)
	if !ok {
		return false
	}
	instant, ok := m.resolveInstant(property.parameters["TZID"], value, form)
	if !ok {
		return false
	}
	if !recurrenceShiftedProperties.contains(property.name) {
		return !start.After(instant) && end.After(instant)
	}
	return m.shiftedInstantInTimeRange(instant, property.name, node, parent, start, end)
}

// inferredTimeRangeProperties are the two properties §9.9 directs the
// property-level test at an inferred value for when the component carries no
// such property: a VEVENT's DTEND and a VTODO's DUE both become
// DTSTART+DURATION.
var inferredTimeRangeProperties = map[string]string{
	"VEVENT": "DTEND",
	"VTODO":  "DUE",
}

// inferredPropertyInTimeRange applies the §9.9 property-level overlap to the
// effective DTEND or DUE of a component that spells a DURATION instead. It
// reports false for any other property, and for a component whose own
// properties already answer, which the caller has tested first.
func (m calendarTimeRangeMatcher) inferredPropertyInTimeRange(name string, node, parent *icalNode, start, end time.Time) bool {
	name = strings.ToUpper(name)
	if inferredTimeRangeProperties[node.name] != name {
		return false
	}
	dtstart, ok := m.dateValue(node, "DTSTART", noShift)
	if !ok {
		return false
	}
	duration, ok := componentDuration(node, "DURATION")
	if !ok {
		return m.inheritsSeriesEnd(node) &&
			m.shiftedInstantInTimeRange(m.eventOccurrenceEnd(node, dtstart, noShift), name, node, parent, start, end)
	}
	return m.shiftedInstantInTimeRange(m.startPlusDuration(dtstart, duration), name, node, parent, start, end)
}

// inheritsSeriesEnd reports whether node is a RANGE=THISANDFUTURE override
// writing no end for the instances it governs, which last as long as an
// occurrence of its series and end where that length, one the series writes,
// has them end.
func (m calendarTimeRangeMatcher) inheritsSeriesEnd(node *icalNode) bool {
	if node.name != "VEVENT" || !thisAndFutureOverride(node) || node.count("DTEND")+node.count("DURATION") > 0 {
		return false
	}
	_, master, ok := m.governedSeries(node, m.root)
	return ok && master.count("DTEND")+master.count("DURATION") > 0
}

// shiftedInstantInTimeRange applies `start <= value AND end > value` to the
// value as each generated recurrence instance carries it, since §9.9 requires
// every instance to be considered and makes one match enough. The instances of
// a series a RANGE=THISANDFUTURE override governs carry the override's value.
func (m calendarTimeRangeMatcher) shiftedInstantInTimeRange(instant time.Time, name string, node, parent *icalNode, start, end time.Time) bool {
	described, master, governed := m.governedSeries(node, parent)
	governed = governed && described == node
	if !governed {
		master = m.recurrenceMaster(node, parent)
	}
	inRange := func(instance recurrenceInstance) bool {
		effective := instance.shift.apply(instant)
		if governed || master == node {
			occurrence := instanceTiming(m, m.root, master, instance)
			if value, ok := m.dateValue(occurrence, name, noShift); ok {
				effective = value.instant
			} else if name == "DTEND" || name == "DUE" {
				if start, ok := m.dateValue(occurrence, "DTSTART", noShift); ok {
					effective = start.instant.Add(instance.duration)
				}
			}
		}
		return !start.After(effective) && end.After(effective)
	}
	if !governed {
		return m.anyInstanceMatches(node, master, start, end, inRange)
	}
	if node != master && !start.After(instant) && end.After(instant) {
		return true
	}
	return m.anyDescribedInstanceMatches(node, described, master, start, end, inRange)
}
