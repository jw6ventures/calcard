package dav

import (
	"slices"
	"strconv"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// maxAlarmRuns is how many alarms expansion writes one repeating alarm of an
// instance as, and alarmRunSpan how far from its first firing the zone's clock
// changes are followed to split it. A zone changing its clocks twice a year
// reaches both about together.
const (
	maxAlarmRuns = 32
	alarmRunSpan = 15 * 366 * 24 * time.Hour
)

// writeAlarms rewrites the alarms of expanded, whose dates and end are already
// written, that count nominal days from a time expansion rewrote in UTC, for
// the reason writeNominalDuration rewrites a DURATION. A relative TRIGGER is
// written as the time that elapses between its anchor and its firing, and a
// repeating alarm as those of alarmRuns.
func writeAlarms(m calendarTimeRangeMatcher, expanded *icalNode) {
	var children []*icalNode
	for _, child := range expanded.children {
		if child.name == "VALARM" {
			children = append(children, writtenAlarms(m, expanded, child)...)
		} else {
			children = append(children, child)
		}
	}
	expanded.children = children
}

// writtenAlarms is alarm, one of expanded, as writeAlarms writes it.
func writtenAlarms(m calendarTimeRangeMatcher, expanded, alarm *icalNode) []*icalNode {
	trigger, ok := alarm.first("TRIGGER")
	if !ok {
		return []*icalNode{alarm}
	}
	duration, relative := ical.ParseDuration(trigger.value)
	var anchor icalTimeValue
	if relative {
		anchor, ok = m.alarmAnchor(expanded, trigger, noShift)
	} else {
		anchor, ok = m.dateValue(alarm, "TRIGGER", noShift)
	}
	if !ok || !anchor.rewritten {
		return []*icalNode{alarm}
	}
	clock := m.clock(anchor)
	first := duration.After(anchor.instant, clock)
	if duration.Days != 0 {
		setProperty(alarm, "TRIGGER", exactDurationValue(first.Sub(anchor.instant)))
	}
	repeat, every, ok := alarmRepeats(alarm)
	if !ok || repeat == 0 || every.Days == 0 {
		return []*icalNode{alarm}
	}
	runs, ok := m.alarmRuns(first, repeat, every, clock)
	if !ok {
		return []*icalNode{alarm}
	}
	alarms := make([]*icalNode, len(runs))
	for i, run := range runs {
		written := &icalNode{name: alarm.name, properties: slices.Clone(alarm.properties), children: alarm.children}
		if i > 0 {
			// RFC 9074 §4 has a UID name one alarm.
			written.properties = dropProperties(written.properties, nameSet("UID"))
			if relative {
				setProperty(written, "TRIGGER", exactDurationValue(run.first.Sub(anchor.instant)))
			} else {
				setProperty(written, "TRIGGER", run.first.UTC().Format(utcDateTimeLayout))
			}
		}
		if run.repeat == 0 {
			written.properties = dropProperties(written.properties, nameSet("REPEAT", "DURATION"))
		} else {
			setProperty(written, "REPEAT", strconv.Itoa(run.repeat))
			setProperty(written, "DURATION", exactDurationValue(run.interval))
		}
		alarms[i] = written
	}
	return alarms
}

// setProperty gives every property of node carrying name value.
func setProperty(node *icalNode, name, value string) {
	for i, property := range node.properties {
		if property.name == name {
			node.properties[i].value = value
		}
	}
}

// alarmRun is a stretch of an alarm's firings the same time apart: first, and
// repeat more, each interval after the one before.
type alarmRun struct {
	first    time.Time
	repeat   int
	interval time.Duration
}

// alarmRuns splits the firings of an alarm firing at first and repeat times
// more, each every after the one before on clock, into runs one DURATION can
// state the interval of. The interval is the same between two changes of the
// clock's offset, so only the firings on either side of one are placed.
//
// It splits off at most maxAlarmRuns, and follows the clock for alarmRunSpan:
// the last run carries every firing left at the interval of a day of 24 hours,
// so firings years after the instance may stray by a clock change. ok is false
// where the clock's changes cannot be listed, or the request's pool runs out,
// which fails the expansion.
func (m calendarTimeRangeMatcher) alarmRuns(first time.Time, repeat int, every ical.Duration, clock ical.LocalClock) ([]alarmRun, bool) {
	zone, ok := clock.(zoneClock)
	if !ok {
		return nil, false
	}
	usual := every.At24Hours()
	span := alarmRunSpan
	if longest := every.Longest(); longest < span/time.Duration(repeat) {
		span = time.Duration(repeat) * longest
	}
	offsets, ok := zone.offsets(first, first.Add(span))
	if !ok || !m.pool.Spend(firingWorkUnits+len(offsets)) {
		return nil, false
	}

	var runs []alarmRun
	fires, left := first, repeat
	for change := 1; ; {
		for change < len(offsets) && !offsets[change].From.After(fires) {
			change++
		}
		if change >= len(offsets) || len(runs) == maxAlarmRuns-1 {
			return appendRun(runs, alarmRun{first: fires, repeat: left, interval: usual}), true
		}
		if !m.pool.Spend(2 * firingWorkUnits) {
			return nil, false
		}
		run := alarmRun{first: fires, repeat: min(left, int((offsets[change].From.Sub(fires)-1)/usual)), interval: usual}
		last := fires.Add(time.Duration(run.repeat) * usual)
		if run.repeat == 0 && left > 0 {
			last = every.After(fires, clock)
			run.repeat, run.interval = 1, last.Sub(fires)
		}
		runs = appendRun(runs, run)
		if left -= run.repeat; left == 0 {
			return runs, true
		}
		fires = every.After(last, clock)
		if left--; !fires.After(last) {
			return nil, false
		}
	}
}

// appendRun is runs with run after them, joined to the last where it goes on at
// the same interval: a change of the clock need not change the interval over it.
func appendRun(runs []alarmRun, run alarmRun) []alarmRun {
	if len(runs) > 0 {
		last := &runs[len(runs)-1]
		if last.interval == run.interval && last.first.Add(time.Duration(last.repeat+1)*last.interval).Equal(run.first) {
			last.repeat += run.repeat + 1
			return runs
		}
	}
	return append(runs, run)
}
