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
	if inferredTimeRangeProperties[node.name] != strings.ToUpper(name) {
		return false
	}
	dtstart, ok := m.dateValue(node, "DTSTART", noShift)
	if !ok {
		return false
	}
	duration, ok := componentDuration(node, "DURATION")
	if !ok {
		return false
	}
	return m.shiftedInstantInTimeRange(dtstart.instant.Add(duration), name, node, parent, start, end)
}

// shiftedInstantInTimeRange applies `start <= value AND end > value` to the
// value as each generated recurrence instance carries it, since §9.9 requires
// every instance to be considered and makes one match enough.
func (m calendarTimeRangeMatcher) shiftedInstantInTimeRange(instant time.Time, name string, node, parent *icalNode, start, end time.Time) bool {
	master := m.recurrenceMaster(node, parent)
	matched := false
	expandable, settled := m.visitRecurrenceInstances(node, master, start, end, func(instance recurrenceInstance) bool {
		effective := instance.shift.apply(instant)
		if master == node {
			occurrence := expandedInstance(m, m.root, master, instance)
			if value, ok := m.dateValue(occurrence, name, noShift); ok {
				effective = value.instant
			} else if name == "DTEND" || name == "DUE" {
				if start, ok := m.dateValue(occurrence, "DTSTART", noShift); ok {
					effective = start.instant.Add(instance.duration)
				}
			}
		}
		matched = !start.After(effective) && end.After(effective)
		return matched
	})
	if !expandable {
		return true
	}
	return matched || !settled
}
