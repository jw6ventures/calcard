package dav

import "time"

// maxHeldDescribedSeries bounds the expansions a matcher holds divided among
// the components describing their instances. The filters of one query ask about
// few ranges, but each alarm lead widens the range by its own length, and a
// resource may carry any number of alarms.
const maxHeldDescribedSeries = 8

// describedSeries is a recurrence set expanded over a range, its instances
// held under the component describing each: the master, or the
// RANGE=THISANDFUTURE override governing it. settled is false when it may be
// missing some.
type describedSeries struct {
	instances map[*icalNode][]recurrenceInstance
	settled   bool
}

// governedSeries is the component whose instances node is judged on -- node, or
// the one enclosing an alarm -- with the master of its recurrence set. ok is
// false unless that component is the master, or a RANGE=THISANDFUTURE override,
// of a set some such override governs part of: in every other set the master
// describes each instance its pattern generates, and each override the one it
// replaces.
func (m calendarTimeRangeMatcher) governedSeries(node, parent *icalNode) (described, master *icalNode, ok bool) {
	described = node
	if !recurringTimeRangeComponents.contains(node.name) {
		described = parent
	}
	if described == nil {
		return nil, nil, false
	}
	master = m.seriesMaster(described)
	if master == nil || !m.hasRecurrenceSet(master) || described != master && !thisAndFutureOverride(described) {
		return nil, nil, false
	}
	if _, placed := m.seriesStart(master, noShift); !placed {
		return nil, nil, false
	}
	return described, master, len(m.overrideIndex(m.root, master).thisAndFuture) > 0
}

// describedSetInTimeRange is componentSetInTimeRange over only the instances
// node describes, or the component enclosing it for an alarm, so conditions on
// that component's content are judged on the instances that have it. An
// override is judged where it stands as well, which is the one place it has
// when it names a slot its series does not generate.
func (m calendarTimeRangeMatcher) describedSetInTimeRange(node, parent *icalNode, start, end time.Time) bool {
	described, master, ok := m.governedSeries(node, parent)
	if !ok || hasAbsoluteAlarmTrigger(node) {
		return m.componentSetInTimeRange(node, parent, start, end)
	}
	if described != master && m.componentInTimeRange(node, parent, start, end, noShift) {
		return true
	}
	return m.anyDescribedInstanceMatches(node, described, master, start, end, func(instance recurrenceInstance) bool {
		occurrence := instanceTiming(m, m.root, master, instance)
		if node == described {
			return m.componentInTimeRange(occurrence, parent, start, end, noShift)
		}
		return m.componentInTimeRange(node, occurrence, start, end, noShift)
	})
}

// anyDescribedInstanceMatches is anyInstanceMatches over only the instances of
// master's recurrence set that described describes, charging each to the
// request's pool and reading an answer cut short as a match, as it does.
func (m calendarTimeRangeMatcher) anyDescribedInstanceMatches(node, described, master *icalNode, start, end time.Time, matches func(recurrenceInstance) bool) bool {
	series := m.describeSeries(node, master, start, end)
	for _, instance := range series.instances[described] {
		if !m.pool.Spend(instanceWorkUnits) || matches(instance) {
			return true
		}
	}
	return !series.settled
}

// describeSeries expands master's recurrence set over the range instances reach
// [start, end] from, widened for node when it is an alarm, and divides it among
// the components describing its instances. The set is expanded once for all the
// components asking about one range, since a resource may carry any number of
// overrides. Reading the set and each of its instances is charged to the
// request's pool.
func (m calendarTimeRangeMatcher) describeSeries(node, master *icalNode, start, end time.Time) *describedSeries {
	dtstart, _ := m.seriesStart(master, noShift)
	start, end = m.instanceScanRange(node, dtstart, m.occurrenceWindow(master, dtstart), start, end)
	key := seriesRangeKey{master: master, start: start, end: end}
	if m.indexes != nil {
		if series, ok := m.indexes.described[key]; ok {
			return series
		}
	}

	series := &describedSeries{instances: make(map[*icalNode][]recurrenceInstance)}
	if !m.pool.Spend(len(m.raw) / seriesOctetsPerUnit) {
		return series
	}
	overrides := m.overrideIndex(m.root, master)
	refused := false
	expandable, settled := m.visitRecurrenceInstances(master, master, start, end, func(instance recurrenceInstance) bool {
		if refused = !m.pool.Spend(instanceWorkUnits); refused {
			return true
		}
		describing := overrides.describing(master, instance.slotShift.apply(dtstart.instant), instance.slotDate)
		series.instances[describing] = append(series.instances[describing], instance)
		return false
	})
	series.settled = expandable && settled && !refused

	if m.indexes != nil {
		if m.indexes.described == nil || len(m.indexes.described) >= maxHeldDescribedSeries {
			m.indexes.described = make(map[seriesRangeKey]*describedSeries)
		}
		m.indexes.described[key] = series
	}
	return series
}
