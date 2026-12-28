package dav

import (
	"slices"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// bodyEdit replaces raw[start:end] with text: an insertion where start and end
// are equal, a removal where text is empty.
type bodyEdit struct {
	start, end int
	text       string
	// unfolded, when set, is text as one unfolded line, which a body too
	// close to its size limit for the folds of text takes instead.
	unfolded string
}

// unfoldedEdits returns edits with each rewritten line written unfolded.
func unfoldedEdits(edits []bodyEdit) []bodyEdit {
	out := make([]bodyEdit, len(edits))
	for i, edit := range edits {
		if edit.unfolded != "" {
			edit.text = edit.unfolded
		}
		out[i] = edit
	}
	return out
}

func editsDelta(edits []bodyEdit) int64 {
	var delta int64
	for _, edit := range edits {
		delta += int64(len(edit.text) - (edit.end - edit.start))
	}
	return delta
}

// applyBodyEdits splices edits into raw. Edits starting at one offset are
// applied in the order given. ok is false when two edits overlap: both replace
// one octet, or one inserts inside the span another replaces. An insertion
// where a replaced span starts or ends overlaps nothing.
func applyBodyEdits(raw string, edits []bodyEdit) (edited string, ok bool) {
	if len(edits) == 0 {
		return raw, true
	}
	slices.SortStableFunc(edits, func(a, b bodyEdit) int { return a.start - b.start })
	var out strings.Builder
	out.Grow(len(raw) + int(max(editsDelta(edits), 0)))
	replacedStart, cursor := 0, 0 // the last replaced span, which ends at cursor.
	for _, edit := range edits {
		insertion := edit.start == edit.end
		if edit.start < cursor && !(insertion && edit.start == replacedStart) {
			return "", false
		}
		if edit.start > cursor {
			out.WriteString(raw[cursor:edit.start])
			cursor = edit.start
		}
		out.WriteString(edit.text)
		if !insertion {
			replacedStart, cursor = edit.start, edit.end
		}
	}
	out.WriteString(raw[cursor:])
	return out.String(), true
}

// editsOutsideReplacements returns edits, which replace or insert whole lines,
// without those inside a span one of replacements replaces: a blank line in a
// definition that is itself removed needs no removal of its own.
func editsOutsideReplacements(edits, replacements []bodyEdit) []bodyEdit {
	spans := slices.DeleteFunc(slices.Clone(replacements), func(edit bodyEdit) bool { return edit.start == edit.end })
	slices.SortFunc(spans, func(a, b bodyEdit) int { return a.start - b.start })
	return slices.DeleteFunc(slices.Clone(edits), func(edit bodyEdit) bool {
		// The first span ending after edit starts is the only one it can be in.
		i, _ := slices.BinarySearchFunc(spans, edit.start, func(span bodyEdit, start int) int { return span.end - start - 1 })
		return i < len(spans) && spans[i].start < edit.end && edit.end <= spans[i].end
	})
}

// completeCalendarObject is the body a submitted object that the validator
// accepted is stored as: raw, which ical.TrimLeading leaves as it is, whose
// unfolded content lines are lines and whose components are root, with the
// edits blankLineEdits, oneDayDateEndEdits, tzidRewriteEdits,
// requiredPropertyEdits and hostTimezoneEdits describe.
// tzidRewriteEdits' trims are made unconditionally, like blankLineEdits and
// oneDayDateEndEdits: trimming or dropping a TZID only shrinks the unfolded
// line, and the day after a date is as long as the date, so either line is
// written folded only while the folds keep the object within limit octets. Its
// UTC rewrites, like requiredPropertyEdits' and hostTimezoneEdits', are made
// only while the object stays within limit octets, folded or else unfolded, so
// a client can always write back what it read: rewriting a value naming UTC
// removes a whole ";TZID=..." parameter while adding one "Z" per value it
// qualifies, which grows a line with more values in its list than the
// parameter held letters. Everything else in raw is kept octet for octet.
// Each line is rewritten by one edit at most, and a definition
// hostTimezoneEdits replaces is removed whole, without the edits inside it
// (editsOutsideReplacements). Should two edits overlap all the same, raw, which
// the validator accepted, is stored as it is.
// generate has ical.VTimezone's contract, and countedEnd is as
// hostTimezoneSpans reads it.
func completeCalendarObject(raw string, lines []string, root *icalNode, countedEnd, now time.Time, generate func(tzid string, first, last time.Time) (string, bool), limit int64) string {
	offsets, ok := logicalLineOffsets(raw, lines)
	if !ok {
		return raw
	}
	edits := blankLineEdits(lines, offsets)
	dateEnds := oneDayDateEnds(lines)
	trims, utcRewrites := tzidRewriteEdits(raw, lines, offsets, root, dateEnds)
	trims = append(trims, oneDayDateEndEdits(raw, offsets, dateEnds)...)
	size := int64(len(raw)) + editsDelta(edits)
	if size+editsDelta(trims) > limit {
		trims = unfoldedEdits(trims)
	}
	edits = append(edits, trims...)
	size += editsDelta(trims)
	if size+editsDelta(utcRewrites) > limit {
		utcRewrites = unfoldedEdits(utcRewrites)
	}
	if size+editsDelta(utcRewrites) <= limit {
		edits = append(edits, utcRewrites...)
		size += editsDelta(utcRewrites)
	}
	if required := requiredPropertyEdits(raw, lines, offsets, now); size+editsDelta(required) <= limit {
		edits = append(edits, required...)
	}
	zones := hostTimezoneEdits(raw, lines, offsets, root, countedEnd, generate)
	outsideZones := editsOutsideReplacements(edits, zones)
	if int64(len(raw))+editsDelta(outsideZones)+editsDelta(zones) <= limit {
		edits = append(outsideZones, zones...)
	}
	completed, ok := applyBodyEdits(raw, edits)
	if !ok {
		return raw
	}
	return completed
}

// blankLineEdits removes each empty line inside the object, lines and offsets
// being as completeCalendarObject reads them. RFC 5545 §3.1's grammar has no
// empty content line, so one is not handed on to other clients, while the
// object around it, which every reader here reads past it, is kept. Line
// breaks after the object's last line are not inside it and are kept.
func blankLineEdits(lines []string, offsets []int) []bodyEdit {
	last := len(lines) - 1
	for last >= 0 && strings.TrimSpace(lines[last]) == "" {
		last--
	}
	var edits []bodyEdit
	for i, line := range lines[:last+1] {
		if strings.TrimSpace(line) == "" && offsets[i+1] > offsets[i] {
			edits = append(edits, bodyEdit{start: offsets[i], end: offsets[i+1]})
		}
	}
	return edits
}

// calDAVServerProdID is the PRODID of the iCalendar objects the server writes.
const calDAVServerProdID = "-//CalCard//CalDAV Server//EN"

// requiredPropertyEdits adds the properties RFC 5545 requires that the
// validator does not: VERSION and PRODID of the VCALENDAR (§3.6), in that
// order after its BEGIN line, and DTSTAMP of each VEVENT, VTODO, VJOURNAL and
// VFREEBUSY, after the component's UID. Outside scheduling, §3.8.7.2 makes
// DTSTAMP equivalent to LAST-MODIFIED, so the stamp is the component's
// LAST-MODIFIED, else its CREATED, else now: an object that says when it was
// changed is stored the same way however often it is written. A property the
// object carries, whatever its value, is left as it is. Each inserted line ends
// as the line before it does.
func requiredPropertyEdits(raw string, lines []string, offsets []int, now time.Time) []bodyEdit {
	type insertion struct {
		after       int
		name, value string
	}
	var insertions []insertion
	stamp := now.UTC().Format("20060102T150405Z")
	depth, calendarBegin := 0, -1
	hasVersion, hasProdID := false, false
	type schedulingComponent struct {
		begin, uid            int
		stamped               bool
		lastModified, created string
	}
	var component *schedulingComponent
	for i, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		switch {
		case ical.HasPrefixFold(line, "BEGIN:"):
			depth++
			scheduled := scheduledComponentTypes.contains(strings.ToUpper(strings.TrimSpace(line[len("BEGIN:"):])))
			switch {
			case depth == 1:
				calendarBegin = i
			case depth == 2 && scheduled:
				component = &schedulingComponent{begin: i, uid: -1}
			}
		case ical.HasPrefixFold(line, "END:"):
			if depth == 2 && component != nil {
				if !component.stamped {
					after := component.uid
					if after < 0 {
						after = component.begin
					}
					value := stamp
					switch {
					case component.lastModified != "":
						value = component.lastModified
					case component.created != "":
						value = component.created
					}
					insertions = append(insertions, insertion{after: after, name: "DTSTAMP", value: value})
				}
				component = nil
			}
			depth--
		default:
			keyPart, value, ok := ical.SplitContentLine(line)
			if !ok {
				continue
			}
			name := strings.ToUpper(strings.TrimSpace(ical.PropertyName(keyPart)))
			switch {
			case depth == 2 && component != nil && name == "LAST-MODIFIED" && component.lastModified == "":
				component.lastModified = strings.TrimSpace(value)
			case depth == 2 && component != nil && name == "CREATED" && component.created == "":
				component.created = strings.TrimSpace(value)
			case depth == 1 && name == "VERSION":
				hasVersion = true
			case depth == 1 && name == "PRODID":
				hasProdID = true
			case depth == 2 && component != nil && name == "UID" && component.uid < 0:
				component.uid = i
			case depth == 2 && component != nil && name == "DTSTAMP":
				component.stamped = true
			}
		}
	}
	if calendarBegin >= 0 {
		var calendar []insertion
		if !hasVersion {
			calendar = append(calendar, insertion{after: calendarBegin, name: "VERSION", value: ical.Version})
		}
		if !hasProdID {
			calendar = append(calendar, insertion{after: calendarBegin, name: "PRODID", value: calDAVServerProdID})
		}
		insertions = append(calendar, insertions...)
	}
	edits := make([]bodyEdit, 0, len(insertions))
	for _, inserted := range insertions {
		at := offsets[inserted.after+1]
		newline := lineEndingBefore(raw, at)
		if newline == "" {
			return nil
		}
		edits = append(edits, bodyEdit{start: at, end: at, text: inserted.name + ":" + inserted.value + newline})
	}
	return edits
}

// oneDayDateEndEdits replaces each line dateEnds, as oneDayDateEnds returns it,
// holds, keeping its line ending.
func oneDayDateEndEdits(raw string, offsets []int, dateEnds map[int]string) []bodyEdit {
	edits := make([]bodyEdit, 0, len(dateEnds))
	for i, line := range dateEnds {
		start, end := offsets[i], offsets[i+1]
		edits = append(edits, rewrittenLineEdit(start, end, line, lineEndingBefore(raw, end)))
	}
	return edits
}

// oneDayDateEnds is, by its index in lines, what each VEVENT's DATE DTEND equal
// to its DATE DTSTART is stored as: the day after. Calendar applications export
// a one-day event that way, which RFC 5545 §3.8.2.2 does not admit -- DTEND is
// later than DTSTART, and a DATE DTEND is the day after the event's last
// (§3.6.1) -- and every reader here already reads it as occupying its day. The
// line keeps its name and parameters, less a TZID, which RFC 5545 §3.2.19 does
// not let qualify a DATE; a DTEND before its DTSTART, and a DATE-TIME one, are
// left as they are.
func oneDayDateEnds(lines []string) map[int]string {
	type dateLine struct {
		index          int
		keyPart, value string
	}
	dateEnds := make(map[int]string)
	depth := 0
	inEvent := false
	var start, end *dateLine
	for i, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		switch {
		case ical.HasPrefixFold(line, "BEGIN:"):
			depth++
			if depth == 2 {
				inEvent = strings.EqualFold(strings.TrimSpace(line[len("BEGIN:"):]), "VEVENT")
				start, end = nil, nil
			}
		case ical.HasPrefixFold(line, "END:"):
			if depth == 2 && inEvent && start != nil && end != nil {
				startForm, startOK := parseICalDateForm(start.value)
				endForm, endOK := parseICalDateForm(end.value)
				if day, err := time.Parse("20060102", end.value); err == nil && startOK && endOK &&
					startForm == icalDateOnly && endForm == icalDateOnly && start.value == end.value {
					keyPart := withoutTZIDParameters(end.keyPart, tzidParameters(end.keyPart))
					dateEnds[end.index] = keyPart + ":" + day.AddDate(0, 0, 1).Format(ical.DateLayout)
				}
			}
			if depth == 2 {
				inEvent = false
			}
			depth--
		case depth == 2 && inEvent:
			keyPart, value, ok := ical.SplitContentLine(line)
			if !ok {
				continue
			}
			property := dateLine{index: i, keyPart: keyPart, value: strings.TrimSpace(value)}
			switch name := strings.ToUpper(strings.TrimSpace(ical.PropertyName(keyPart))); {
			case name == "DTSTART" && start == nil:
				start = &property
			case name == "DTEND" && end == nil:
				end = &property
			}
		}
	}
	return dateEnds
}

// rewrittenLineEdit replaces raw[start:end], a logical line that ended in
// newline, with line, folded as rewrittenLine folds it, or unfolded where the
// size limit leaves no room for the folds.
func rewrittenLineEdit(start, end int, line, newline string) bodyEdit {
	return bodyEdit{start: start, end: end, text: rewrittenLine(line, newline), unfolded: line + newline}
}

// rewrittenLine is the content line line, written in place of one that ended
// in newline: folded at character boundaries as RFC 5545 §3.1 asks of a
// generated line, with newline between its folds, and ending in newline. A
// line that ended the object without one ends the same way, folded with CRLF.
func rewrittenLine(line, newline string) string {
	if newline == "" {
		return strings.TrimSuffix(foldedLine(line, "\r\n"), "\r\n")
	}
	return foldedLine(line, newline)
}

// lineEndingBefore is the line ending raw holds just before offset, or "" when
// none ends there.
func lineEndingBefore(raw string, offset int) string {
	switch {
	case strings.HasSuffix(raw[:offset], "\r\n"):
		return "\r\n"
	case strings.HasSuffix(raw[:offset], "\r"):
		return "\r"
	case strings.HasSuffix(raw[:offset], "\n"):
		return "\n"
	}
	return ""
}

// firstKeptComponentLine is the index of the first line opening a component
// inside the VCALENDAR root that is not in a removed range, keyed by its start
// line and holding its end.
func firstKeptComponentLine(lines []string, removed map[int]int) (int, bool) {
	depth := 0
	for i := 0; i < len(lines); i++ {
		if end, skip := removed[i]; skip {
			i = end - 1
			continue
		}
		switch line := lines[i]; {
		case ical.HasPrefixFold(line, "BEGIN:"):
			if depth == 1 && i > 0 {
				return i, true
			}
			depth++
		case ical.HasPrefixFold(line, "END:"):
			depth--
		}
	}
	return 0, false
}

// logicalLineOffsets returns where in raw each of lines, its unfolded content
// lines as ical.UnfoldLines splits them, starts, followed by len(raw).
// ical.UnfoldLines skips what ical.TrimLeading drops, so raw must have been
// trimmed by it. ok is false when raw does not hold as many content lines.
func logicalLineOffsets(raw string, lines []string) (offsets []int, ok bool) {
	offsets = make([]int, 0, len(lines)+1)
	for start := 0; start < len(raw); {
		offsets = append(offsets, start)
		_, start = logicalLineEnd(raw, start)
	}
	// ical.UnfoldLines reads a final line ending as ending one more, empty,
	// line, which starts where raw ends.
	for len(offsets) < len(lines) {
		offsets = append(offsets, len(raw))
	}
	if len(offsets) != len(lines) {
		return nil, false
	}
	return append(offsets, len(raw)), true
}

// logicalLineEnd returns where the content line starting at start ends, after
// any lines folded into it, and where the next one starts.
func logicalLineEnd(raw string, start int) (end, next int) {
	for {
		end, next = physicalLineEnd(raw, start)
		if next >= len(raw) || (raw[next] != ' ' && raw[next] != '\t') {
			return end, next
		}
		start = next
	}
}

func physicalLineEnd(raw string, start int) (end, next int) {
	index := strings.IndexAny(raw[start:], "\r\n")
	if index < 0 {
		return len(raw), len(raw)
	}
	end = start + index
	if raw[end] == '\r' && end+1 < len(raw) && raw[end+1] == '\n' {
		return end, end + 2
	}
	return end, end + 1
}

// canonicalLegacyLines returns raw with the lines an object may have been
// stored with before RFC 5545's grammar was enforced on them written within
// it, saying what they were read as.
//
// Every duration that ical.ParseDuration reads but ical.ValidDuration refuses
// (§3.3.6) is written as ical.FormatDuration spells the days and the time
// ParseDuration reads. It reads the durations strictDurations checks: DURATION, a relative
// TRIGGER, and the duration that ends a period of an RDATE or FREEBUSY. An
// EXDATE or RDATE that uniformDateList refuses is written as two, one holding
// its dates and one the rest.
//
// A rewritten line is folded as rewrittenLine folds it; every other octet is
// kept. A body the rewrite takes past the size limit is refused by the
// validation that follows.
func canonicalLegacyLines(raw string) string {
	var b strings.Builder
	changed := false
	for start := 0; start < len(raw); {
		end, next := logicalLineEnd(raw, start)
		unfolded, _ := unfoldedLine(raw[start:end])
		rewritten := splitMixedDateList(unfolded)
		if line, ok := canonicalDurationLine(unfolded); ok {
			rewritten = []string{line}
		}
		if len(rewritten) > 0 {
			if !changed {
				b.Grow(len(raw) + 64)
				b.WriteString(raw[:start])
				changed = true
			}
			for _, line := range rewritten {
				b.WriteString(rewrittenLine(line, raw[end:next]))
			}
		} else if changed {
			b.WriteString(raw[start:next])
		}
		start = next
	}
	if !changed {
		return raw
	}
	return b.String()
}

// splitMixedDateList is line, when it is an EXDATE or RDATE whose list holds
// both dates and other values, as a line for each, with the name and
// parameters of the one it was; nil for any other line.
func splitMixedDateList(line string) []string {
	keyPart, value, found := ical.SplitContentLine(line)
	if !found || !isDateListProperty(strings.ToUpper(strings.TrimSpace(ical.PropertyName(keyPart)))) {
		return nil
	}
	dates, others := partitionDateList(value)
	if len(dates) == 0 || len(others) == 0 {
		return nil
	}
	return []string{keyPart + ":" + strings.Join(dates, ","), keyPart + ":" + strings.Join(others, ",")}
}

// canonicalDurationLine is line with its legacy durations spelled in the
// grammar, as canonicalLegacyLines describes, or ok false when it has
// none.
func canonicalDurationLine(line string) (string, bool) {
	keyPart, value, found := ical.SplitContentLine(line)
	if !found {
		return "", false
	}
	switch name := strings.ToUpper(strings.TrimSpace(ical.PropertyName(keyPart))); {
	case name == "DURATION":
		value, found = canonicalDuration(value)
	case name == "TRIGGER" && !ical.PropertyParamEquals(keyPart, "VALUE", "DATE-TIME"):
		value, found = canonicalDuration(value)
	case name == "FREEBUSY" || (name == "RDATE" && ical.PropertyParamEquals(keyPart, "VALUE", "PERIOD")):
		value, found = canonicalPeriodDurations(value)
	default:
		return "", false
	}
	return keyPart + ":" + value, found
}

// canonicalDuration is value spelled as ical.FormatDuration spells the days and
// the time ical.ParseDuration reads, when ical.ValidDuration refuses it but
// ParseDuration reads it. 24 hours are not a day, so neither becomes the other.
func canonicalDuration(value string) (string, bool) {
	if ical.ValidDuration(value) {
		return value, false
	}
	duration, ok := ical.ParseDuration(value)
	if !ok {
		return value, false
	}
	return ical.FormatDuration(duration), true
}

// canonicalPeriodDurations is canonicalDuration for the duration ending each
// period of a PERIOD list.
func canonicalPeriodDurations(value string) (string, bool) {
	periods := strings.Split(value, ",")
	changed := false
	for i, period := range periods {
		start, end, found := strings.Cut(period, "/")
		if !found {
			continue
		}
		if _, isDate := parseICalDateForm(strings.TrimSpace(end)); isDate {
			continue
		}
		if canonical, ok := canonicalDuration(end); ok {
			periods[i], changed = start+"/"+canonical, true
		}
	}
	return strings.Join(periods, ","), changed
}
