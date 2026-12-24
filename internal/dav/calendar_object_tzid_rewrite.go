package dav

import (
	"slices"
	"strings"
	"unicode"

	"github.com/jw6ventures/calcard/internal/ical"
)

// tzidRewrittenProperties are the properties RFC 5545 §3.2.19 lets a TZID
// qualify that the write path rewrites outside every VTIMEZONE, matching the
// v1.2.0 repair's own scope.
var tzidRewrittenProperties = nameSet("DTSTART", "DTEND", "DUE", "RECURRENCE-ID", "EXDATE", "RDATE")

// tzidRewriteEdits rewrites, on every DTSTART, DTEND, DUE, RECURRENCE-ID,
// EXDATE and RDATE outside every VTIMEZONE, the TZID parameter DAVx5's
// relaxed ical4j parsing misreads:
//   - a value equal to UTC, compared without regard to case after trimming
//     and unquoting (ical.UTCName), is written in its UTC form, a "Z"
//     appended to each date-time it qualifies -- every value of a list, and
//     both parts of a period whose own part is a date-time rather than a
//     duration -- with the TZID parameter removed, unless root defines a
//     zone of that very name, as the readers look a TZID up, away from zero
//     (heldUTCTZIDs);
//   - a TZID on a property whose values are all DATEs, which RFC 5545
//     §3.2.19 does not let a TZID qualify, is dropped;
//   - every other value, including one naming UTC that a hold keeps, is
//     trimmed of surrounding white space, its quoting kept.
//
// Each rewritten line is folded again (rewrittenLine).
//
// It is one linear pass over lines, the logical lines logicalLineOffsets
// already split raw into, reading only the property lines named above and
// rewriting a whole logical line at once so a fold never has to be
// re-written in place. The lines dateEnds, as oneDayDateEnds returns it, holds
// are left to oneDayDateEndEdits, which drops their TZID too.
func tzidRewriteEdits(raw string, lines []string, offsets []int, root *icalNode, dateEnds map[int]string) (trims, utcRewrites []bodyEdit) {
	held := heldUTCTZIDs(root)
	depth := 0
	timezoneDepth := 0 // 0 outside every VTIMEZONE, else the depth it was opened at.
	for i, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		switch {
		case ical.HasPrefixFold(line, "BEGIN:"):
			depth++
			if timezoneDepth == 0 && strings.EqualFold(strings.TrimSpace(line[len("BEGIN:"):]), "VTIMEZONE") {
				timezoneDepth = depth
			}
		case ical.HasPrefixFold(line, "END:"):
			if timezoneDepth != 0 && depth == timezoneDepth {
				timezoneDepth = 0
			}
			depth--
		case timezoneDepth != 0:
			// Inside a VTIMEZONE: an observance's DTSTART is a local time by
			// definition, and ical4j ignores a TZID there, so nothing is
			// rewritten.
		default:
			if _, isDateEnd := dateEnds[i]; isDateEnd {
				continue
			}
			if edit, isUTCRewrite, ok := tzidRewriteLineEdit(raw, line, offsets[i], offsets[i+1], held); ok {
				if isUTCRewrite {
					utcRewrites = append(utcRewrites, edit)
				} else {
					trims = append(trims, edit)
				}
			}
		}
	}
	return trims, utcRewrites
}

// tzidRewriteLineEdit is the edit tzidRewriteEdits makes to one property line,
// spanning [lineStart, lineEnd) in raw, or ok false when the line needs none:
// it does not name one of tzidRewrittenProperties, carries no TZID
// parameter, or every TZID parameter it carries already has nothing to trim
// and, unless it is one of the names held holds, does not name UTC.
// It returns isUTCRewrite true for an edit that removes a
// TZID parameter and appends "Z" to the values it qualified -- the one shape
// that can grow a line, on an EXDATE or RDATE list with more values than the
// removed parameter held letters -- and false for one that only trims a
// TZID's value, which never does.
func tzidRewriteLineEdit(raw, line string, lineStart, lineEnd int, held map[string]struct{}) (edit bodyEdit, isUTCRewrite, ok bool) {
	property, ok := readICalProperty(line, readSubmitted)
	if !ok || !tzidRewrittenProperties.contains(property.name) {
		return bodyEdit{}, false, false
	}
	tzid, hasTZID := property.parameters["TZID"]
	if !hasTZID {
		return bodyEdit{}, false, false
	}
	// readICalProperty admits TZID repeated with the same value
	// (conflictingICalendarParameter refuses only a differing repeat), so
	// every occurrence on the line is rewritten the same way, not only the
	// first: leaving a later repeat as submitted would store a line PUT's own
	// revalidation then refuses -- a conflicting repeat, for a trim, or a
	// value validICalDateValue no longer admits once the first is in UTC
	// form and the rest still names it.
	parameters := tzidParameters(property.keyPart)
	if len(parameters) == 0 {
		return bodyEdit{}, false, false
	}
	newline := lineEndingBefore(raw, lineEnd)
	// property.parameters["TZID"] is trimmed of white space outside its
	// quotes, as readICalProperty reads a parameter, but not, for a quoted
	// value, of white space just inside them, which every reader that places
	// a value by this TZID trims again on its own (icalInstants among them).
	// This rewrite does too, trimming to what those readers already use.
	// §3.2.19: a TZID qualifies no DATE, so on a DATE value it places nothing
	// and is dropped, which only shortens the line.
	if dateValuedProperty(property) {
		return rewrittenLineEdit(lineStart, lineEnd, withoutTZIDParameters(property.keyPart, parameters)+":"+property.value, newline), false, true
	}
	trimmed := strings.TrimSpace(tzid)
	_, isHeld := held[trimmed]
	if ical.UTCName(trimmed) && !isHeld {
		isPeriods := property.name == "RDATE" && strings.EqualFold(property.parameters["VALUE"], "PERIOD")
		newKeyPart := withoutTZIDParameters(property.keyPart, parameters)
		newValue := utcRewrittenValue(property.value, isPeriods)
		return rewrittenLineEdit(lineStart, lineEnd, newKeyPart+":"+newValue, newline), true, true
	}
	// Every other value is trimmed, its quoting kept -- a name other than
	// UTC, and one naming UTC that a private definition of that very name holds back:
	// the value stays what it was, but DAVx5 still keeps its white space, so
	// an untrimmed one still names no zone it has.
	if newKeyPart := withTZIDValuesReplaced(property.keyPart, parameters, trimmed); newKeyPart != property.keyPart {
		return rewrittenLineEdit(lineStart, lineEnd, newKeyPart+":"+property.value, newline), false, true
	}
	return bodyEdit{}, false, false
}

// withoutDateTZIDs returns lines, an object's unfolded content lines, with the
// TZID dropped from each property the write path drops it from as
// tzidRewriteLineEdit does -- one of tzidRewrittenProperties outside every
// VTIMEZONE whose values are all DATEs -- sharing lines when there is none.
// Every reader of a stored object places a DATE carrying a TZID in that zone,
// so the object's dates are read from these lines to agree with the body that
// is stored.
func withoutDateTZIDs(lines []string) []string {
	out := lines
	depth, timezoneDepth := 0, 0
	for i, line := range lines {
		switch {
		case ical.HasPrefixFold(line, "BEGIN:"):
			depth++
			if timezoneDepth == 0 && strings.EqualFold(strings.TrimSpace(line[len("BEGIN:"):]), "VTIMEZONE") {
				timezoneDepth = depth
			}
			continue
		case ical.HasPrefixFold(line, "END:"):
			if depth == timezoneDepth {
				timezoneDepth = 0
			}
			depth--
			continue
		case timezoneDepth != 0:
			continue
		}
		if keyPart, _, ok := ical.SplitContentLine(line); !ok ||
			!tzidRewrittenProperties.contains(strings.ToUpper(strings.TrimSpace(ical.PropertyName(keyPart)))) {
			continue
		}
		property, ok := readICalProperty(line, readSubmitted)
		if _, zoned := property.parameters["TZID"]; !ok || !zoned || !tzidRewrittenProperties.contains(property.name) || !dateValuedProperty(property) {
			continue
		}
		if len(out) > 0 && &out[0] == &lines[0] {
			out = slices.Clone(lines)
		}
		out[i] = withoutTZIDParameters(property.keyPart, tzidParameters(property.keyPart)) + ":" + property.value
	}
	return out
}

// dateValuedProperty reports whether every value property carries is a DATE,
// which RFC 5545 §3.2.19 forbids a TZID to qualify.
func dateValuedProperty(property icalProperty) bool {
	for value := range strings.SplitSeq(property.value, ",") {
		if form, ok := parseICalDateForm(strings.TrimSpace(value)); !ok || form != icalDateOnly {
			return false
		}
	}
	return true
}

// tzidParameter is one TZID parameter found on a date-valued property's key
// part, as tzidParameters finds it.
type tzidParameter struct {
	// paramStart and paramEnd delimit the whole parameter, its leading ";"
	// included, so removing keyPart[paramStart:paramEnd] drops it entirely.
	paramStart, paramEnd int
	// valueStart and valueEnd delimit what replacing
	// keyPart[valueStart:valueEnd] with a value rewrites in place: the whole
	// text after "=" up to the parameter's end, white space included, since
	// nothing else marks where the value ends and none of the white space
	// around it, quoted or not, belongs once the value is trimmed.
	valueStart, valueEnd int
	// quoted is whether the value is in double quotes, which a replacement
	// writes again around the new value.
	quoted bool
}

// tzidParameters finds every TZID parameter on a date-valued property's key
// part, matched the way readICalProperty matches a parameter name: split on
// ";" outside quotes, without regard to case or surrounding white space.
// RFC 5545 §3.2.19 admits at most one, but readICalProperty accepts it
// repeated with the same value, so every occurrence is returned, in order,
// for the caller to rewrite alike.
func tzidParameters(keyPart string) []tzidParameter {
	var parameters []tzidParameter
	segmentStart := 0
	inQuotes := false
	for i := 0; i <= len(keyPart); i++ {
		switch {
		case i < len(keyPart) && keyPart[i] == '"':
			inQuotes = !inQuotes
		case i == len(keyPart) || (!inQuotes && keyPart[i] == ';'):
			name, value, found := strings.Cut(keyPart[segmentStart:i], "=")
			if found && strings.EqualFold(strings.TrimSpace(name), "TZID") {
				trimmed := strings.TrimFunc(value, unicode.IsSpace)
				parameters = append(parameters, tzidParameter{
					paramStart: segmentStart - 1, paramEnd: i,
					valueStart: segmentStart + len(name) + 1, valueEnd: i,
					quoted: len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"',
				})
			}
			segmentStart = i + 1
		}
	}
	return parameters
}

// withoutTZIDParameters returns keyPart with every one of parameters removed
// entirely.
func withoutTZIDParameters(keyPart string, parameters []tzidParameter) string {
	var b strings.Builder
	cursor := 0
	for _, parameter := range parameters {
		b.WriteString(keyPart[cursor:parameter.paramStart])
		cursor = parameter.paramEnd
	}
	b.WriteString(keyPart[cursor:])
	return b.String()
}

// withTZIDValuesReplaced returns keyPart with every one of parameters' value
// replaced by value, each parameter's own quoting, if any, kept and the white
// space around it dropped.
func withTZIDValuesReplaced(keyPart string, parameters []tzidParameter, value string) string {
	var b strings.Builder
	cursor := 0
	for _, parameter := range parameters {
		b.WriteString(keyPart[cursor:parameter.valueStart])
		if parameter.quoted {
			b.WriteString(`"` + value + `"`)
		} else {
			b.WriteString(value)
		}
		cursor = parameter.valueEnd
	}
	b.WriteString(keyPart[cursor:])
	return b.String()
}

// utcRewrittenValue rewrites value, a property value whose TZID naming UTC is
// being removed, to its UTC form: a "Z" appended to each date-time it holds,
// across a comma-separated list and, within a period's two parts when
// isPeriods, both -- a period's duration part is left as it is, since RFC
// 5545 §3.3.9 reads neither a Z nor a TZID into it.
func utcRewrittenValue(value string, isPeriods bool) string {
	items := strings.Split(value, ",")
	for i, item := range items {
		if !isPeriods {
			items[i] = utcRewrittenDateTime(item)
			continue
		}
		start, end, hasSlash := strings.Cut(item, "/")
		rewritten := utcRewrittenDateTime(start)
		if hasSlash {
			if _, isDateTime := parseICalDateForm(strings.TrimSpace(end)); isDateTime {
				end = utcRewrittenDateTime(end)
			}
			rewritten += "/" + end
		}
		items[i] = rewritten
	}
	return strings.Join(items, ",")
}

// utcRewrittenDateTime appends "Z" to value's date-time, keeping any white
// space around it exactly as written.
func utcRewrittenDateTime(value string) string {
	trimmedLeft := strings.TrimLeftFunc(value, unicode.IsSpace)
	leading := value[:len(value)-len(trimmedLeft)]
	trimmed := strings.TrimRightFunc(trimmedLeft, unicode.IsSpace)
	trailing := trimmedLeft[len(trimmed):]
	return leading + trimmed + "Z" + trailing
}
