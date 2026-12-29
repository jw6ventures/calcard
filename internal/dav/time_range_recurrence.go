package dav

import (
	"errors"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// recurrenceInstance is one generated occurrence expressed as offsets from the
// master's series start (seriesStartName): where the occurrence falls, and
// which slot of the pattern it belongs to. The two differ only when a
// RANGE=THISANDFUTURE override moved it, and a caller writing a RECURRENCE-ID
// out needs the slot rather than the occurrence (RFC 5545 §3.8.4.4). Where
// either starts on a DATE, it is named by its date instead, as
// ical.RecurrenceInstance has it: slotDate is the date a slot of a DATE series
// names, and startDate and days the date an occurrence of DATE content starts
// on and the days it spans.
type recurrenceInstance struct {
	shift     instantShift
	slotShift instantShift
	// duration is how long the occurrence lasts, and length what ends one
	// starting at a DATE-TIME, as ical.RecurrenceInstance has it.
	duration  time.Duration
	length    ical.Duration
	slotDate  time.Time
	startDate time.Time
	days      int
}

// seriesRangeKey names one recurrence set expanded over one range.
type seriesRangeKey struct {
	master     *icalNode
	start, end time.Time
}

// seriesExpansion is every instance of a recurrence set over [start, end], as
// visitRecurrenceInstances reports them, for a caller that owes the whole set
// rather than one instance of it, and what the expansion found of each of the
// set's RANGE=THISANDFUTURE overrides. settled is false as well when the slot
// of an override the range places is left unanswered, since the set may then
// leave that override standing for itself, which a caller owing the whole set
// cannot rule out.
type seriesExpansion struct {
	start, end          time.Time
	instances           []recurrenceInstance
	expandable, settled bool
	thisAndFuture       map[*icalNode]*thisAndFutureSlot
}

// thisAndFutureSlot is what an expansion over a range found of one
// RANGE=THISANDFUTURE override: whether the set generates the slot its
// RECURRENCE-ID names, which carries the override, and, once read, whether
// the range places it. An answer of ical.RecurrenceSlotNotGenerated alone
// says the set carries no instance of it; every other answer is read as
// carried.
type thisAndFutureSlot struct {
	override          recurrenceOverride
	answer            ical.RecurrenceSlotAnswer
	placed, readPlace bool
}

// standsAlone reports whether override is a RANGE=THISANDFUTURE override of
// series that stands for itself in the range series was expanded over: the
// range places it, by the §9.9 test of its own component, and the set does
// not carry it. One naming a slot the set never generates -- a date its
// EXDATEs leave out, or one no period of the rule reaches -- is carried by no
// instance, and stands for itself as calendar-query and free-busy read it.
func (m calendarTimeRangeMatcher) standsAlone(root *icalNode, series *seriesExpansion, override *icalNode) bool {
	slot, ok := series.thisAndFuture[override]
	return ok && slot.answer == ical.RecurrenceSlotNotGenerated && m.slotPlaced(root, series, slot)
}

// slotPlaced reports whether the §9.9 test of the override's own component
// places it in the range series was expanded over, reading it once; one of a
// component §9.9 defines no test for is placed in every range. A VEVENT
// starting at or after the range's end is passed over before its end is read.
func (m calendarTimeRangeMatcher) slotPlaced(root *icalNode, series *seriesExpansion, slot *thisAndFutureSlot) bool {
	if slot.readPlace {
		return slot.placed
	}
	slot.readPlace = true
	start, end := series.start, series.end
	switch override := slot.override; {
	case !calendarTimeRangeComponents.contains(override.node.name):
		slot.placed = true
	case override.node.name != "VEVENT":
		slot.placed = m.componentInTimeRange(override.node, root, start, end, noShift)
	default:
		if dtstart, ok := overrideStart(m, override); ok && dtstart.instant.Before(end) {
			slot.placed = periodInTimeRange(dtstart.instant, m.eventOccurrenceEnd(override.node, dtstart, noShift), start, end)
		}
	}
	return slot.placed
}

// expandSeries is master's recurrence set, root's master of its type,
// expanded over [start, end], once per matcher however many components ask.
// The expansion's walk is widened by as far as the RANGE=THISANDFUTURE
// overrides move their instances, so it passes the slot every override it
// places in the range names and answers whether the set carries it. One it
// does not pass is looked up, on the walk's work budget, only when the range
// places it, the one case a caller writing it out has to know; the slot of
// one the walk passes is matched without the override's own dates being read.
func (m calendarTimeRangeMatcher) expandSeries(root, master *icalNode, start, end time.Time) *seriesExpansion {
	key := seriesRangeKey{master: master, start: start, end: end}
	if m.indexes != nil {
		if expanded, ok := m.indexes.series[key]; ok {
			return expanded
		}
	}
	// The override index reads every override's RECURRENCE-ID, which a set
	// carrying none of RANGE=THISANDFUTURE has no question to spend on.
	var overrides []recurrenceOverride
	for _, child := range root.children {
		if child.name == master.name && thisAndFutureOverride(child) {
			overrides = m.overrideIndex(root, master).thisAndFuture
			break
		}
	}
	expanded := &seriesExpansion{start: start, end: end, thisAndFuture: make(map[*icalNode]*thisAndFutureSlot, len(overrides))}
	slots := make([]*thisAndFutureSlot, len(overrides))
	ids := make([]ical.RecurrenceSlotID, len(overrides))
	for i, override := range overrides {
		slots[i] = &thisAndFutureSlot{override: override}
		ids[i] = ical.RecurrenceSlotID{Instant: override.recurrenceID, Date: override.date}
		if _, seen := expanded.thisAndFuture[override.node]; !seen {
			expanded.thisAndFuture[override.node] = slots[i]
		}
	}
	placed := func(i int) bool { return m.slotPlaced(root, expanded, slots[i]) }
	var answers []ical.RecurrenceSlotAnswer
	answers, expanded.expandable, expanded.settled = m.visitRecurrenceSet(master, master, start, end, ids, placed, func(instance recurrenceInstance) bool {
		expanded.instances = append(expanded.instances, instance)
		return false
	})
	if !expanded.expandable {
		expanded.instances, expanded.settled = nil, false
	}
	for i, answer := range answers {
		slots[i].answer = answer
		if answer == ical.RecurrenceSlotUnanswered {
			expanded.settled = false
		}
	}
	if m.indexes != nil {
		if m.indexes.series == nil {
			m.indexes.series = make(map[seriesRangeKey]*seriesExpansion)
		}
		m.indexes.series[key] = expanded
	}
	return expanded
}

// instanceWorkUnits is what reading the dates of one generated instance is
// charged to the request's pool, and seriesOctetsPerUnit how many octets of
// the resource one unit reads again for the recurrence set. Both cost about
// what the units an evaluation spends on candidates do.
const (
	instanceWorkUnits   = 50
	seriesOctetsPerUnit = 32
)

// anyInstanceMatches reports whether matches holds for an instance of
// master's recurrence set reaching the range, or for node alone when master is
// nil. Each instance is charged to the request's pool before it is judged, and
// so is reading the set again for each alarm of a component, since neither the
// alarms nor the instances they reach are otherwise bounded together.
//
// An answer cut short is a match: a set this server cannot expand, one only
// partly visited, and one the pool ran out on may all hold an instance in the
// range, and leaving the resource out would hide one that does occur there.
func (m calendarTimeRangeMatcher) anyInstanceMatches(node, master *icalNode, start, end time.Time, matches func(recurrenceInstance) bool) bool {
	if master != nil && node != master && !m.pool.Spend(len(m.raw)/seriesOctetsPerUnit) {
		return true
	}
	matched := false
	expandable, settled := m.visitRecurrenceInstances(node, master, start, end, func(instance recurrenceInstance) bool {
		matched = master != nil && !m.pool.Spend(instanceWorkUnits) || matches(instance)
		return matched
	})
	return matched || !expandable || !settled
}

// visitRecurrenceInstances hands visit each instance of the recurrence set that
// reaches the range, carrying its effective duration and original identity, and
// stops as soon as visit returns true. expandable is false when nothing here can
// be enumerated at all. settled is false when the instances visited are only
// part of the set and none of them ended the visit, which a caller deciding a
// §9.9 match has to read as "no answer" rather than "no match".
func (m calendarTimeRangeMatcher) visitRecurrenceInstances(node, master *icalNode, start, end time.Time, visit func(recurrenceInstance) bool) (expandable, settled bool) {
	_, expandable, settled = m.visitRecurrenceSet(node, master, start, end, nil, nil, visit)
	return expandable, settled
}

// visitRecurrenceSet is visitRecurrenceInstances, answering as well, per
// ical.VisitRecurrenceInstancesAndSlots, whether master's recurrence set
// generates the slot each of ids names, looking up one its walk does not pass
// only when needed has it. A set this server cannot enumerate is read as the
// expansion reads one, as its start and RDATEs alone, and one without a
// start (seriesStartName) answers nothing, leaving answers short of ids.
func (m calendarTimeRangeMatcher) visitRecurrenceSet(node, master *icalNode, start, end time.Time, ids []ical.RecurrenceSlotID, needed func(int) bool, visit func(recurrenceInstance) bool) (answers []ical.RecurrenceSlotAnswer, expandable, settled bool) {
	if master == nil {
		visit(recurrenceInstance{})
		return nil, true, true
	}
	dtstart, ok := m.seriesStart(master, noShift)
	if !ical.SupportedRecurrenceRule(master.value("RRULE")) {
		if ok && len(ids) > 0 {
			answers, _ = ical.VisitRecurrenceInstancesAndSlots(m.raw, master.name, dtstart.instant, m.occurrenceWindow(master, dtstart),
				start, end, ical.MaxRecurrenceInstances+2, m, ids, needed, m.pool, func(ical.RecurrenceInstance) bool { return false })
		}
		return answers, false, false
	}
	if !ok {
		visit(recurrenceInstance{})
		return nil, true, true
	}
	window := m.occurrenceWindow(master, dtstart)
	scanStart, scanEnd := m.instanceScanRange(node, dtstart, window, start, end)
	// Inclusive candidate bounds can add an instance at each endpoint that the
	// component-specific test excludes. The output budget is checked after that test.
	answers, err := ical.VisitRecurrenceInstancesAndSlots(m.raw, master.name, dtstart.instant, window,
		scanStart, scanEnd, ical.MaxRecurrenceInstances+2, m, ids, needed, m.pool,
		func(instance ical.RecurrenceInstance) bool {
			return visit(recurrenceInstance{
				shift:     shiftBetween(dtstart.instant, instance.Start),
				slotShift: shiftBetween(dtstart.instant, instance.RecurrenceID),
				duration:  instance.End.Sub(instance.Start),
				length:    instance.Length,
				slotDate:  instance.RecurrenceDate,
				startDate: instance.StartDate,
				days:      instance.Days,
			})
		})
	// Exhausting the budget is not a failure of the report. The instances
	// visited settle a match on their own, since an instance had to reach the
	// range to be generated at all, and their silence about the rest of the set
	// is reported as unsettled rather than as an error: the callers answer that
	// the way they answer a frequency this server cannot expand, by keeping the
	// resource. Refusing instead would lose every other resource of the
	// collection over one "repeats daily, no end date" event, and a range
	// holding more instances than one resource may store is an ordinary
	// request, not a malformed one.
	truncated := errors.Is(err, ical.ErrRecurrenceExpansionLimit)
	if err != nil && !truncated {
		*m.expansionError = err
		return answers, false, false
	}
	// A truncated set settles a match it contains. Whether it settles the
	// absence of one is the caller's question, and truncated is what tells it
	// apart: §9.9 needs only one instance, while the §9.6.5 expansion owes the
	// whole set and refuses the resource on the same signal.
	return answers, true, !truncated
}

// instanceScanRange is [start, end] widened by as far as an alarm node fires
// from the instance it belongs to, in a series starting at dtstart whose
// occurrences last window.
func (m calendarTimeRangeMatcher) instanceScanRange(node *icalNode, dtstart icalTimeValue, window ical.Duration, start, end time.Time) (time.Time, time.Time) {
	lead := m.alarmScanLead(node, window.LongestOn(m.clock(dtstart)))
	if lead <= 0 {
		return start, end
	}
	return start.Add(-lead), end.Add(lead)
}

func (m calendarTimeRangeMatcher) hasRecurrenceSet(node *icalNode) bool {
	return recurringTimeRangeComponents.contains(node.name) &&
		(node.count("RRULE") > 0 || node.count("RDATE") > 0)
}

// occurrenceWindow is what ends one occurrence of node, counted from its start:
// the length each instance of a recurrence set lasts, and that bounds the scan
// for them. It is deliberately the widest reading each component admits,
// because the exact §9.9 condition is applied to every candidate afterwards.
// A VEVENT's is the extent eventOccurrenceEnd gives it. The nominal days of a
// DURATION stay days, for each instance to count from its own start.
//
// An occurrence starting on a DATE spans whole days, and its window is those
// days: ical's recurrence expansion reads the count from it and spans each
// instance of a DATE series that many dates from its own. A
// VTODO counts them to the date of its DUE, else in the days its DURATION
// reaches into, as an event does.
func (m calendarTimeRangeMatcher) occurrenceWindow(node *icalNode, dtstart icalTimeValue) ical.Duration {
	if dtstart.isDate {
		days := 1
		switch node.name {
		case "VEVENT":
			days = m.eventEnd(node, dtstart, noShift).Days()
		case "VTODO":
			if due, ok := m.dateValue(node, "DUE", noShift); ok && due.isDate && !due.date.Before(dtstart.date) {
				days = ical.CivilDaysBetween(dtstart.date, due.date)
			} else if d, ok := componentDuration(node, "DURATION"); ok && d.Sign() >= 0 {
				days = ical.DurationDays(d)
			}
		}
		return ical.Duration{Days: days}
	}
	switch node.name {
	case "VEVENT":
		return m.eventEnd(node, dtstart, noShift).Length()
	case "VTODO":
		if due, ok := m.dateValue(node, "DUE", noShift); ok {
			if d := due.instant.Sub(dtstart.instant); d >= 0 {
				return ical.ExactDuration(d)
			}
		}
	}
	if d, ok := componentDuration(node, "DURATION"); ok && d.Sign() >= 0 {
		return d
	}
	return ical.Duration{}
}
