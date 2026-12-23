package dav

import (
	"encoding/base64"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
)

// validateSubmittedCalendarProperties holds a submitted VCALENDAR's UID (RFC
// 7986 §5.3) to naming something, as a component's is, and its LAST-MODIFIED
// (§5.4) to the UTC DATE-TIME within the date limits a component's is held
// to; every inline binary value in the object to validInlineBinary, every
// duration to ical.ValidDuration, every EXDATE and RDATE to
// uniformDateList, and every event's or task's end to
// submittedEndMatchesStart. COPY/MOVE of stored objects is not held to any of
// these: an object stored before they applied must stay copyable and movable,
// and every reader goes on reading it as it did.
func validateSubmittedCalendarProperties(root *icalNode) *calendarObjectFault {
	corrupt := walkICalNodes(root, func(node *icalNode) bool {
		if !submittedEndMatchesStart(node) {
			return true
		}
		for _, property := range node.properties {
			if !validInlineBinary(property) || !strictDurations(node, property) || !uniformDateList(property) {
				return true
			}
		}
		return false
	})
	if corrupt {
		return invalidCalendarData()
	}
	for _, property := range root.properties {
		if property.name == "UID" && strings.TrimSpace(property.value) == "" {
			return invalidCalendarData()
		}
		if property.name != "LAST-MODIFIED" {
			continue
		}
		values, ok := icalPropertyDateValues(root, root, property)
		if !ok {
			return invalidCalendarData()
		}
		minDate, maxDate := ical.DateLimits()
		if fault := dateLimitFault(values, minDate, maxDate); fault != nil {
			return fault
		}
	}
	return nil
}

// uniformDateList reports whether property, when it is an EXDATE or RDATE,
// holds only DATEs or only values that are not: RFC 5545 §3.8.5.1 and §3.8.5.2
// give the whole list one value type. A TZID qualifies no DATE (§3.2.19), so
// tzidRewriteEdits could not correct one on a list holding both.
func uniformDateList(property icalProperty) bool {
	if !isDateListProperty(property.name) {
		return true
	}
	dates, others := partitionDateList(property.value)
	return len(dates) == 0 || len(others) == 0
}

func isDateListProperty(name string) bool {
	return name == "EXDATE" || name == "RDATE"
}

// partitionDateList is the DATEs of a comma-separated list, and its other
// values, each in the list's order.
func partitionDateList(list string) (dates, others []string) {
	for value := range strings.SplitSeq(list, ",") {
		if form, ok := parseICalDateForm(strings.TrimSpace(value)); ok && form == icalDateOnly {
			dates = append(dates, value)
		} else {
			others = append(others, value)
		}
	}
	return dates, others
}

// submittedEndMatchesStart reports whether node's DTEND, for a VEVENT, or DUE,
// for a VTODO, is a date with local time exactly when its DTSTART is, as RFC
// 5545 §3.8.2.2 and §3.8.2.3 require: a floating end read against a fixed
// start gives the component a different length for every reader's zone.
// validateComponentDateRelationships has already held the two to one value
// type and a valid spelling.
func submittedEndMatchesStart(node *icalNode) bool {
	var endName string
	switch node.name {
	case "VEVENT":
		endName = "DTEND"
	case "VTODO":
		endName = "DUE"
	default:
		return true
	}
	start, hasStart := node.first("DTSTART")
	end, hasEnd := node.first(endName)
	if !hasStart || !hasEnd {
		return true
	}
	startForm, startOK := parseICalDateForm(start.value)
	endForm, endOK := parseICalDateForm(end.value)
	return !startOK || !endOK || floatingLocalTime(start, startForm) == floatingLocalTime(end, endForm)
}

// strictDurations reports whether every duration property of node carries is
// one ical.ValidDuration accepts: a DURATION, a VALARM's relative TRIGGER, and
// the duration that ends a PERIOD of an RDATE or FREEBUSY.
func strictDurations(node *icalNode, property icalProperty) bool {
	switch {
	case property.name == "DURATION":
		return ical.ValidDuration(property.value)
	case property.name == "TRIGGER" && node.name == "VALARM":
		return strings.EqualFold(property.parameters["VALUE"], "DATE-TIME") || ical.ValidDuration(property.value)
	case property.name == "FREEBUSY" || (property.name == "RDATE" && strings.EqualFold(property.parameters["VALUE"], "PERIOD")):
		for period := range strings.SplitSeq(property.value, ",") {
			_, end, _ := strings.Cut(strings.TrimSpace(period), "/")
			if _, isDate := parseICalDateForm(end); !isDate && !ical.ValidDuration(end) {
				return false
			}
		}
	}
	return true
}

// validInlineBinary reports whether property, when it carries inline binary,
// is the base64 RFC 5545 requires: §3.2.7 makes VALUE=BINARY say
// ENCODING=BASE64, and §3.3.1 makes such a value decode. Padding may be left
// out, which changes nothing the value decodes to.
func validInlineBinary(property icalProperty) bool {
	binary := strings.EqualFold(strings.TrimSpace(property.parameters["VALUE"]), "BINARY")
	encoding, encoded := property.parameters["ENCODING"]
	base64Encoded := encoded && strings.EqualFold(strings.TrimSpace(encoding), "BASE64")
	if !base64Encoded {
		return !binary
	}
	_, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(strings.TrimSpace(property.value), "="))
	return err == nil
}
