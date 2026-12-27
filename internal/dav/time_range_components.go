package dav

import (
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

func (m calendarTimeRangeMatcher) componentInTimeRange(node, parent *icalNode, start, end time.Time, shift instantShift) bool {
	switch node.name {
	case "VEVENT":
		return m.eventInTimeRange(node, start, end, shift)
	case "VTODO":
		return m.todoInTimeRange(node, start, end, shift)
	case "VJOURNAL":
		return m.journalInTimeRange(node, start, end, shift)
	case "VFREEBUSY":
		return m.freeBusyInTimeRange(node, start, end)
	case "VALARM":
		return m.alarmInTimeRange(node, parent, start, end, shift)
	default:
		return false
	}
}

// eventInTimeRange implements the §9.9 VEVENT table. RFC 5545 makes DTSTART
// required, so a VEVENT without one cannot be placed on a timeline at all.
func (m calendarTimeRangeMatcher) eventInTimeRange(node *icalNode, start, end time.Time, shift instantShift) bool {
	dtstart, ok := m.dateValue(node, "DTSTART", shift)
	if !ok {
		return false
	}
	return periodInTimeRange(dtstart.instant, m.eventOccurrenceEnd(node, dtstart, shift), start, end)
}

// eventEnd is what a VEVENT starting at dtstart writes about where it ends,
// its DTEND moved by shift, for ical.EventEnd to read. An override writing
// neither DTEND nor DURATION lasts as long as an occurrence of its series,
// read from the resource's master as the recurrence expansion reads it, when
// ical.EventEnd.InheritSeriesLength gives it that length.
func (m calendarTimeRangeMatcher) eventEnd(node *icalNode, dtstart icalTimeValue, shift instantShift) ical.EventEnd {
	extent := ical.EventEnd{Start: dtstart.instant, StartIsDate: dtstart.isDate, StartDate: dtstart.date}
	if !dtstart.isDate {
		extent.Clock = m.clock(dtstart)
	}
	if dtend, ok := m.dateValue(node, "DTEND", shift); ok {
		extent.End, extent.HasEnd, extent.EndDate = dtend.instant, true, dtend.date
	}
	extent.Duration, extent.HasDuration = componentDuration(node, "DURATION")
	if node.name == "VEVENT" && node.count("RECURRENCE-ID") > 0 && node.count("DTEND") == 0 && node.count("DURATION") == 0 {
		if master := m.seriesMaster(node); master != nil {
			master = m.timingComponent(master)
			if start, ok := m.dateValue(master, "DTSTART", noShift); ok {
				extent.InheritSeriesLength(start.isDate, m.occurrenceWindow(master, start))
			}
		}
	}
	return extent
}

// seriesMaster is the component of the resource an override of node's type
// overrides an occurrence of: the first of that type with no RECURRENCE-ID.
func (m calendarTimeRangeMatcher) seriesMaster(node *icalNode) *icalNode {
	if m.root == nil {
		return nil
	}
	return m.recurrenceSetMaster(m.root, node)
}

// eventOccurrenceEnd is where an occurrence of a VEVENT starting at dtstart
// ends, by the ical.EventEnd rule every reader of an occurrence shares, with a
// DATE start's dates placed in the matcher's zone.
func (m calendarTimeRangeMatcher) eventOccurrenceEnd(node *icalNode, dtstart icalTimeValue, shift instantShift) time.Time {
	return m.eventEnd(node, dtstart, shift).OccurrenceEnd(func(date time.Time) time.Time {
		return m.dateMidnight(dtstart, date)
	})
}

// startPlusDuration is the DTEND or DUE that a component starting at dtstart
// and writing a DURATION has in effect. RFC 5545 §3.8.2.5 has a DURATION
// beside a DATE count days, and one counting hours is read as the days it
// reaches into, as an event's extent and a recurrence set's length are. A
// negative one, which no component may write, is read at 24 hours a day.
func (m calendarTimeRangeMatcher) startPlusDuration(dtstart icalTimeValue, duration ical.Duration) time.Time {
	switch {
	case dtstart.isDate:
		return m.dateMidnight(dtstart, dtstart.date.AddDate(0, 0, ical.DurationDays(duration)))
	case duration.Sign() < 0:
		return dtstart.instant.Add(duration.At24Hours())
	default:
		return duration.After(dtstart.instant, m.clock(dtstart))
	}
}

// periodInTimeRange reports whether a period intersects [start, end). The
// DTEND row of the §9.9 VEVENT table (start < DTEND AND end > DTSTART) was
// written for events that occupy time, and read literally it would place a
// period ending where it starts nowhere a range can begin. Such a period is an
// instant, the one the table's DURATION = 0 row places with start <= DTSTART
// AND end > DTSTART, and it is matched by that row however its end is written.
func periodInTimeRange(periodStart, periodEnd, start, end time.Time) bool {
	if periodEnd.Equal(periodStart) {
		return !start.After(periodStart) && end.After(periodStart)
	}
	return start.Before(periodEnd) && end.After(periodStart)
}

// todoInTimeRange implements the eight-row §9.9 VTODO table, whose last row
// makes a VTODO carrying none of the five properties match every range.
func (m calendarTimeRangeMatcher) todoInTimeRange(node *icalNode, start, end time.Time, shift instantShift) bool {
	dtstart, hasStart := m.dateValue(node, "DTSTART", shift)
	duration, hasDuration := componentDuration(node, "DURATION")
	due, hasDue := m.dateValue(node, "DUE", shift)

	if hasStart && hasDuration && !hasDue {
		effectiveDue := m.startPlusDuration(dtstart, duration)
		return !start.After(effectiveDue) && (end.After(dtstart.instant) || !end.Before(effectiveDue))
	}
	if hasStart && !hasDuration && hasDue {
		return (start.Before(due.instant) || !start.After(dtstart.instant)) &&
			(end.After(dtstart.instant) || !end.Before(due.instant))
	}
	if hasStart && !hasDuration && !hasDue {
		return !start.After(dtstart.instant) && end.After(dtstart.instant)
	}
	if !hasStart && !hasDuration && hasDue {
		return start.Before(due.instant) && !end.Before(due.instant)
	}

	completed, hasCompleted := m.dateValue(node, "COMPLETED", noShift)
	created, hasCreated := m.dateValue(node, "CREATED", noShift)
	switch {
	case hasCompleted && hasCreated:
		return (!start.After(created.instant) || !start.After(completed.instant)) &&
			(!end.Before(created.instant) || !end.Before(completed.instant))
	case hasCompleted:
		return !start.After(completed.instant) && !end.Before(completed.instant)
	case hasCreated:
		return end.After(created.instant)
	default:
		return true
	}
}

// journalInTimeRange implements the three-row §9.9 VJOURNAL table.
func (m calendarTimeRangeMatcher) journalInTimeRange(node *icalNode, start, end time.Time, shift instantShift) bool {
	dtstart, ok := m.dateValue(node, "DTSTART", shift)
	if !ok {
		return false
	}
	if dtstart.isDate {
		return start.Before(m.dateMidnight(dtstart, dtstart.date.AddDate(0, 0, 1))) && end.After(dtstart.instant)
	}
	return !start.After(dtstart.instant) && end.After(dtstart.instant)
}

// freeBusyInTimeRange implements the three-row §9.9 VFREEBUSY table. A DURATION
// is ignored here, as §9.9 says outright, because it carries a different meaning
// inside a VFREEBUSY.
func (m calendarTimeRangeMatcher) freeBusyInTimeRange(node *icalNode, start, end time.Time) bool {
	dtstart, hasStart := m.dateValue(node, "DTSTART", noShift)
	dtend, hasEnd := m.dateValue(node, "DTEND", noShift)
	if hasStart && hasEnd {
		return !start.After(dtend.instant) && end.After(dtstart.instant)
	}
	for _, property := range node.properties {
		if property.name != "FREEBUSY" {
			continue
		}
		for _, period := range strings.Split(property.value, ",") {
			periodStart, periodEnd, ok := m.freeBusyPeriod(property, strings.TrimSpace(period))
			if !ok {
				continue
			}
			if start.Before(periodEnd) && end.After(periodStart) {
				return true
			}
		}
	}
	return false
}

// freeBusyPeriod reads one RFC 5545 §3.3.9 PERIOD value, in either its
// explicit-end or its start-plus-duration form.
func (m calendarTimeRangeMatcher) freeBusyPeriod(property icalProperty, value string) (time.Time, time.Time, bool) {
	rawStart, rawEnd, found := strings.Cut(value, "/")
	if !found {
		return time.Time{}, time.Time{}, false
	}
	form, ok := parseICalDateForm(strings.TrimSpace(rawStart))
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	placed := icalTimeValue{inUTC: form == icalUTCDateTime, tzid: property.parameters["TZID"]}
	start, ok := m.resolveInstant(property.parameters["TZID"], strings.TrimSpace(rawStart), form)
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	rawEnd = strings.TrimSpace(rawEnd)
	if strings.HasPrefix(strings.ToUpper(rawEnd), "P") || strings.HasPrefix(strings.ToUpper(rawEnd), "-P") {
		duration, ok := ical.ParseDuration(rawEnd)
		if !ok {
			return time.Time{}, time.Time{}, false
		}
		placed.instant = start
		return start, m.startPlusDuration(placed, duration), true
	}
	endForm, ok := parseICalDateForm(rawEnd)
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	end, ok := m.resolveInstant(property.parameters["TZID"], rawEnd, endForm)
	if !ok {
		return time.Time{}, time.Time{}, false
	}
	return start, end, true
}

// matcherInTimeRange reports whether any component of the parsed resource
// intersects tr under the RFC 4791 §9.9 tables. It is the resource-level test
// free-busy selects with, so it applies the tables to every component §9.9
// defines one for; the calendar-query filter walk scopes the same tables to the
// single component the comp-filter names instead. An object holding no
// VCALENDAR carries no component to judge and intersects nothing.
func matcherInTimeRange(matcher calendarTimeRangeMatcher, tr *timeRange) bool {
	start, end, ok := calendarTimeRangeBounds(tr)
	if !ok || matcher.root == nil {
		return false
	}
	for _, component := range matcher.root.children {
		if !calendarTimeRangeComponents.contains(component.name) {
			continue
		}
		if matcher.componentSetInTimeRange(component, matcher.root, start, end) {
			return true
		}
	}
	return false
}
