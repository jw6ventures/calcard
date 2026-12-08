package dav

import (
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// hostTimezoneEdits inserts, ahead of the object's first component, the host's
// definition of each zone the object names without defining (RFC 4791 §4.1),
// so every client reads its times as the server does. A definition carrying
// the server wrote for such a zone, as ical.TimezoneComponents reports it, is
// replaced: one written back for another year need not cover the new times. A
// zone generate cannot define keeps whatever definition the object carries.
func hostTimezoneEdits(raw string, lines []string, offsets []int, root *icalNode, countedEnd time.Time, generate func(tzid string, first, last time.Time) (string, bool)) []bodyEdit {
	spans := hostTimezoneSpans(root, countedEnd)
	if len(spans) == 0 {
		return nil
	}
	tzids := slices.Sorted(maps.Keys(spans))
	replaced := make(map[string]bool, len(spans))
	var definitions strings.Builder
	for _, tzid := range tzids {
		definition, ok := generate(tzid, spans[tzid].first, spans[tzid].last)
		if !ok {
			continue
		}
		replaced[tzid] = true
		definitions.WriteString(definition)
	}
	if len(replaced) == 0 {
		return nil
	}
	var edits []bodyEdit
	removedEnd := make(map[int]int) // a removed range's end line -> its start line
	removed := make(map[int]int)    // a removed range's start line -> its end line
	for _, timezone := range ical.TimezoneComponents(lines) {
		if timezone.HostDefinition && replaced[timezone.TZID] {
			edits = append(edits, bodyEdit{start: offsets[timezone.Start], end: offsets[timezone.End]})
			removed[timezone.Start], removedEnd[timezone.End] = timezone.End, timezone.Start
		}
	}
	insertAt, ok := firstKeptComponentLine(lines, removed)
	if !ok {
		return nil
	}
	// The line before the insertion is the last one kept ahead of it.
	before := insertAt
	for {
		start, wasRemoved := removedEnd[before]
		if !wasRemoved {
			break
		}
		before = start
	}
	newline := lineEndingBefore(raw, offsets[before])
	if newline == "" {
		newline = "\n"
	}
	inserted := definitions.String()
	if newline != "\r\n" {
		inserted = strings.ReplaceAll(inserted, "\r\n", newline)
	}
	return append(edits, bodyEdit{start: offsets[insertAt], end: offsets[insertAt], text: inserted})
}

// wallClockSpan is the earliest and latest wall clock an object places in one
// zone, held as UTC times with the same fields.
type wallClockSpan struct {
	first, last time.Time
}

func (s *wallClockSpan) include(wall time.Time) {
	if s.first.IsZero() || wall.Before(s.first) {
		s.first = wall
	}
	if wall.After(s.last) {
		s.last = wall
	}
}

// hostTimezoneSpans finds the TZIDs the object names without defining whose
// definition the host holds -- a definition the server generated for one is
// the host's, not the object's -- other than the names of UTC itself, which
// need none (utcTZID), and for each the wall clocks its definition
// has to place: every value written in the zone, and, for a recurrence set
// starting in it, every instance through UNTIL, through countedEnd for a set
// that ends by COUNT, or through CALDAV:max-date-time for one that never ends.
// countedEnd is the latest instant the object's counted series reach, read as
// a wall clock since a definition's span is padded by more than any offset, or
// CALDAV:max-date-time when they cannot be bounded.
func hostTimezoneSpans(root *icalNode, countedEnd time.Time) map[string]*wallClockSpan {
	var defined map[string]struct{}
	for _, child := range root.children {
		if child.name == "VTIMEZONE" && !hostGeneratedTimezone(child) {
			if defined == nil {
				defined = make(map[string]struct{})
			}
			defined[timezoneID(child)] = struct{}{}
			defined[timezoneWrittenID(child)] = struct{}{}
		}
	}
	var spans map[string]*wallClockSpan
	// unplaced holds the names already found to need no span, so each name is
	// looked up once.
	unplaced := make(map[string]struct{})
	spanOf := func(tzid string) *wallClockSpan {
		tzid = strings.TrimSpace(tzid)
		if _, ok := defined[tzid]; ok {
			return nil
		}
		if span, ok := spans[tzid]; ok {
			return span
		}
		if _, ok := unplaced[tzid]; ok {
			return nil
		}
		if _, ok := ical.HostLocation(tzid); !ok || utcTZID(tzid) {
			unplaced[tzid] = struct{}{}
			return nil
		}
		if spans == nil {
			spans = make(map[string]*wallClockSpan)
		}
		span := &wallClockSpan{}
		spans[tzid] = span
		return span
	}
	_, maxDate := ical.DateLimits()
	for _, child := range root.children {
		if child.name == "VTIMEZONE" {
			continue
		}
		walkICalNodes(child, func(node *icalNode) {
			for _, property := range node.properties {
				if tzid, ok := property.parameters["TZID"]; ok && !dateValuedProperty(property) {
					if span := spanOf(tzid); span != nil {
						includeWallClocks(span, property.value)
					}
				}
				if property.name != "RRULE" {
					continue
				}
				dtstart, ok := firstICalProperty(node, "DTSTART")
				if !ok {
					continue
				}
				if span := spanOf(dtstart.parameters["TZID"]); span != nil {
					span.include(recurrenceSetEnd(property.value, countedEnd, maxDate))
				}
			}
		})
	}
	for _, span := range spans {
		if span.first.IsZero() {
			// The zone qualifies no date-time, so it places nothing, and
			// the rules it keeps from CALDAV:max-date-time on define it.
			span.include(maxDate)
		}
	}
	return spans
}

// utcTZID reports whether tzid is a name of UTC itself, in any case
// (ical.UTCName), or of Etc/UTC, which Exchange and scripts write as a TZID.
// Neither needs a generated VTIMEZONE: a value naming plain UTC is rewritten
// to carry no TZID at all wherever heldUTCTZIDs does not hold its name back, and
// Etc/UTC resolves through Java's own zone database, which DAVx5 reads
// correctly as it is. Etc/UTC is matched exactly, since no other spelling of
// it resolves on the host either. Generating either would only make the
// stored object differ from the submitted one where the write path leaves it
// as sent, costing the client its ETag for nothing read any differently.
func utcTZID(tzid string) bool {
	return ical.UTCName(tzid) || strings.TrimSpace(tzid) == "Etc/UTC"
}

// heldUTCTZIDs returns the trimmed TZIDs, spelled exactly, of the UTC-named
// zones (ical.UTCName) root defines away from zero: a VTIMEZONE whose trimmed
// TZID is UTC in any case and which states a TZOFFSETFROM or TZOFFSETTO other
// than ±0000 or ±000000 on any of its observances. Readers look a value's
// TZID up among the object's definitions by its trimmed spelling, the first
// VTIMEZONE of that spelling answering, and only then take a UTC name for UTC
// itself, so a value is that private zone's own time, not UTC, exactly when
// its trimmed TZID is in this set; the write path leaves such a value as the
// object wrote it, its TZID trimmed. Any other UTC-named value, whatever
// zone of another spelling the object defines, is UTC. This is the hold the
// v1.2.0 repair applies (migrations/v1.2.0.sql).
func heldUTCTZIDs(root *icalNode) map[string]struct{} {
	var held map[string]struct{}
	seen := make(map[string]struct{})
	for _, child := range root.children {
		if child.name != "VTIMEZONE" {
			continue
		}
		name := timezoneID(child)
		if _, earlier := seen[name]; earlier || !ical.UTCName(name) {
			continue
		}
		seen[name] = struct{}{}
		for _, observance := range child.children {
			if observance.name != "STANDARD" && observance.name != "DAYLIGHT" {
				continue
			}
			if !zeroUTCOffset(observance.value("TZOFFSETFROM")) || !zeroUTCOffset(observance.value("TZOFFSETTO")) {
				if held == nil {
					held = make(map[string]struct{})
				}
				held[name] = struct{}{}
				break
			}
		}
	}
	return held
}

// zeroUTCOffset reports whether offset, a TZOFFSETFROM or TZOFFSETTO value,
// is zero: a sign followed by 0000 or 000000, with surrounding white space
// trimmed.
func zeroUTCOffset(offset string) bool {
	switch strings.TrimSpace(offset) {
	case "+0000", "-0000", "+000000", "-000000":
		return true
	}
	return false
}

// includeWallClocks adds the date-times of a property value to span: a single
// value, a list, or a list of periods, whose durations carry no wall clock.
func includeWallClocks(span *wallClockSpan, value string) {
	for item := range strings.SplitSeq(value, ",") {
		for part := range strings.SplitSeq(item, "/") {
			if wall, err := ical.ParseDateTime(strings.TrimSpace(part)); err == nil {
				span.include(wall)
			}
		}
	}
}

// recurrenceSetEnd is the latest wall clock an RRULE can reach: its UNTIL,
// read as a wall clock since the definition's span is padded by more than any
// offset; countedEnd for a rule that ends by COUNT; and otherwise
// CALDAV:max-date-time, past which instances of a set with no end only extend
// what the definition already states.
func recurrenceSetEnd(rrule string, countedEnd, maxDate time.Time) time.Time {
	if value, ok := ical.RRuleParam(rrule, "UNTIL"); ok {
		if until, err := ical.ParseDateTime(value); err == nil {
			return until
		}
	}
	if _, counted := ical.RRuleParam(rrule, "COUNT"); counted && countedEnd.Before(maxDate) {
		return countedEnd
	}
	return maxDate
}
