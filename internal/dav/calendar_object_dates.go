package dav

import (
	"net/http"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

// validateComponentDateRelationships applies the component-specific constraints
// that bind DTSTART to an optional end property. These cannot be decided by the
// generic DATE/DATE-TIME parser because the same property has different rules in
// VEVENT, VTODO, and VFREEBUSY.
//
// RFC 5545 wants an event's DTEND and a task's DUE later than DTSTART, but
// calendar applications write zero-length events and tasks due the day they
// start, and §9.9 places such an instant like any other, so an end equal to
// the start is admitted there. A published VFREEBUSY gets nothing from a
// zero-length span and is held to the RFC.
func validateComponentDateRelationships(root *icalNode) *calendarObjectFault {
	var fault *calendarObjectFault
	walkICalNodes(root, func(node *icalNode) {
		if fault != nil {
			return
		}
		switch node.name {
		case "VEVENT":
			if !validOrderedComponentDates(root, node, "DTSTART", "DTEND", false, true) {
				fault = invalidCalendarData()
			}
		case "VTODO":
			if !validOrderedComponentDates(root, node, "DTSTART", "DUE", false, true) {
				fault = invalidCalendarData()
			}
		case "VFREEBUSY":
			if !validOrderedComponentDates(root, node, "DTSTART", "DTEND", true, false) {
				fault = invalidCalendarData()
			}
		}
	})
	return fault
}

func validOrderedComponentDates(root, node *icalNode, startName, endName string, utcOnly, allowEqual bool) bool {
	start, hasStart := firstICalProperty(node, startName)
	end, hasEnd := firstICalProperty(node, endName)

	startForm, startInstant, ok := componentDate(root, start, hasStart, utcOnly)
	if !ok {
		return false
	}
	endForm, endInstant, ok := componentDate(root, end, hasEnd, utcOnly)
	if !ok {
		return false
	}
	if !hasStart || !hasEnd {
		return true
	}
	if (startForm == icalDateOnly) != (endForm == icalDateOnly) {
		return false
	}
	return endInstant.After(startInstant) || (allowEqual && endInstant.Equal(startInstant))
}

func componentDate(root *icalNode, property icalProperty, present, utcOnly bool) (icalDateForm, time.Time, bool) {
	if !present {
		return icalDateOnly, time.Time{}, true
	}
	form, ok := parseICalDateForm(property.value)
	if !ok || !validICalDateValue(property, property.value) || (utcOnly && form != icalUTCDateTime) {
		return icalDateOnly, time.Time{}, false
	}
	instants, ok := icalInstants(root, property, property.value)
	if !ok || len(instants) != 1 {
		return icalDateOnly, time.Time{}, false
	}
	return form, instants[0], true
}

// icalDateForm is which of the three RFC 5545 §3.3.4 and §3.3.5 spellings a
// value uses. There is no fourth: a numeric UTC offset is not a legal iCalendar
// DATE-TIME however readily a tolerant parser accepts one.
type icalDateForm int

const (
	icalDateOnly icalDateForm = iota
	icalFloatingDateTime
	icalUTCDateTime
)

func parseICalDateForm(value string) (icalDateForm, bool) {
	switch {
	case len(value) == len(ical.DateLayout):
		_, err := ical.ParseDateTime(value)
		return icalDateOnly, err == nil
	case len(value) == len("20060102T150405"):
		_, err := ical.ParseDateTime(value)
		return icalFloatingDateTime, err == nil
	case len(value) == len("20060102T150405Z") && strings.HasSuffix(value, "Z"):
		_, err := ical.ParseDateTime(value)
		return icalUTCDateTime, err == nil
	}
	return icalDateOnly, false
}

// utcOnlyDateProperties are the properties RFC 5545 defines as "date with UTC
// time" outright, so neither a DATE nor a floating DATE-TIME satisfies them.
var utcOnlyDateProperties = nameSet("DTSTAMP", "CREATED", "LAST-MODIFIED", "COMPLETED")

// localDateProperties are the properties whose value is a DATE or a DATE-TIME in
// any of the three forms, the TZID parameter deciding which zone a floating one
// names.
var localDateProperties = nameSet("DTSTART", "DTEND", "DUE", "RECURRENCE-ID")

// validateCalendarObjectDateValues checks the form of every DATE and DATE-TIME
// the object carries and bounds each one by the collection's CALDAV:min-date-time
// and CALDAV:max-date-time. §5.2.6 and §5.2.7 make both limits inclusive, so a
// value exactly equal to either is stored.
//
// VTIMEZONE observances are excluded. The limits bound the data a user schedules;
// an observance start is reference data a client ships with it, and the values in
// circulation reach back to 1601, which no useful minimum would admit.
func validateCalendarObjectDateValues(root *icalNode) *calendarObjectFault {
	minDate, maxDate := ical.DateLimits()
	var fault *calendarObjectFault
	for _, child := range root.children {
		if child.name == "VTIMEZONE" {
			continue
		}
		walkICalNodes(child, func(node *icalNode) {
			if fault != nil {
				return
			}
			for _, property := range node.properties {
				values, ok := icalPropertyDateValues(root, node, property)
				if !ok {
					if fault == nil {
						fault = invalidCalendarData()
					}
					return
				}
				if fault == nil {
					fault = dateLimitFault(values, minDate, maxDate)
				}
			}
		})
		if fault != nil {
			return fault
		}
	}
	return nil
}

// dateLimitFault is the precondition the first of values outside
// [minDate, maxDate] fails, or nil when none is.
func dateLimitFault(values []time.Time, minDate, maxDate time.Time) *calendarObjectFault {
	for _, value := range values {
		if value.Before(minDate) {
			return &calendarObjectFault{status: http.StatusForbidden, conditions: []string{"min-date-time"}}
		}
		if value.After(maxDate) {
			return &calendarObjectFault{status: http.StatusForbidden, conditions: []string{"max-date-time"}}
		}
	}
	return nil
}

// icalPropertyDateValues returns the instants a property carries, or false when
// its value is not a legal spelling of the type RFC 5545 gives that property. A
// property that carries no DATE or DATE-TIME at all yields no values and no
// error.
func icalPropertyDateValues(root, node *icalNode, property icalProperty) ([]time.Time, bool) {
	switch {
	case utcOnlyDateProperties.contains(property.name):
		form, ok := parseICalDateForm(property.value)
		if !ok || form != icalUTCDateTime || !validICalDateValue(property, property.value) {
			return nil, false
		}
		return icalInstants(root, property, property.value)
	case localDateProperties.contains(property.name):
		if !validICalDateValue(property, property.value) {
			return nil, false
		}
		return icalInstants(root, property, property.value)
	case property.name == "RRULE":
		return icalRecurrenceUntil(root, node, property)
	case property.name == "EXDATE":
		return icalDateList(root, property)
	case property.name == "RDATE":
		if strings.EqualFold(property.parameters["VALUE"], "PERIOD") {
			// §3.8.5.2: an RDATE period starts where the property's own TZID
			// says, so its start follows the same rules as a DTSTART.
			return icalPeriodList(root, property, false)
		}
		return icalDateList(root, property)
	case property.name == "FREEBUSY" && node.name == "VFREEBUSY":
		// §3.8.2.6: a FREEBUSY period is stated in UTC.
		return icalPeriodList(root, property, true)
	case property.name == "TRIGGER" && node.name == "VALARM":
		return icalTriggerValue(root, property)
	}
	if _, standard := knownICalendarProperties[property.name]; !standard {
		switch strings.ToUpper(strings.TrimSpace(property.parameters["VALUE"])) {
		case "DATE", "DATE-TIME":
			return icalDateList(root, property)
		}
	}
	return nil, true
}

// icalRecurrenceUntil returns the instant the date limits judge an RRULE's
// UNTIL part by. Generated recurrence instances are deliberately absent: RFC
// 4791 bounds submitted values while allowing unoverridden instances to fall
// outside the advertised date range.
func icalRecurrenceUntil(root, node *icalNode, property icalProperty) ([]time.Time, bool) {
	until, _ := ical.RRuleParam(property.value, "UNTIL")
	if until == "" {
		return nil, true
	}

	// A task may recur without a DTSTART, anchored on its DUE (RFC 5545
	// requires no DTSTART of a VTODO), whose value type UNTIL then follows.
	dtstart, ok := firstICalProperty(node, "DTSTART")
	if !ok && node.name == "VTODO" {
		dtstart, ok = firstICalProperty(node, "DUE")
	}
	if !ok {
		return nil, false
	}
	dtstartForm, ok := parseICalDateForm(dtstart.value)
	if !ok {
		return nil, false
	}
	untilForm, ok := parseICalDateForm(until)
	if !ok {
		return nil, false
	}

	// RFC 5545 §3.3.10 ties UNTIL's representation to DTSTART: DATE uses
	// DATE, floating time uses floating time, and UTC or TZID-qualified time
	// uses UTC. A timed series ending on a DATE is admitted too: RFC 2445
	// allowed it, and clients write it. UNTIL is
	// inclusive, so the series runs through that whole day in DTSTART's zone,
	// as the expansion reads it. The limits admit the day when any instant of
	// it lies within them, as they admit a DATE value on its date: its last
	// second is judged against CALDAV:min-date-time, and its first against
	// CALDAV:max-date-time, so a zone's offset from UTC does not refuse a date
	// inside the limits. VTIMEZONE observances are excluded before this helper
	// is called.
	switch {
	case dtstartForm == icalDateOnly:
		if untilForm != icalDateOnly {
			return nil, false
		}
	case untilForm == icalDateOnly:
		zone := ""
		if dtstartForm == icalUTCDateTime {
			zone = "Z"
		}
		first, firstOK := icalInstants(root, dtstart, until+"T000000"+zone)
		last, lastOK := icalInstants(root, dtstart, until+"T235959"+zone)
		if !firstOK || !lastOK || len(first) != 1 || len(last) != 1 {
			return nil, false
		}
		minDate, maxDate := ical.DateLimits()
		switch {
		case last[0].Before(minDate):
			return last, true
		case first[0].After(maxDate):
			return first, true
		}
		// Some instant of the day is within the limits: the latest of its
		// first instant and CALDAV:min-date-time is one.
		if first[0].Before(minDate) {
			return []time.Time{minDate}, true
		}
		return first, true
	case dtstartForm == icalUTCDateTime || strings.TrimSpace(dtstart.parameters["TZID"]) != "":
		if untilForm != icalUTCDateTime {
			return nil, false
		}
	case untilForm != icalFloatingDateTime:
		return nil, false
	}

	parsed, ok := icalInstants(root, icalProperty{keyPart: "UNTIL"}, until)
	if !ok || len(parsed) != 1 {
		return nil, false
	}
	return parsed, true
}

// validICalDateValue applies the RFC 5545 §3.2.19 rules on how a TZID parameter
// may combine with the value it qualifies: never with a DATE, and never with a
// value already stated in UTC.
func validICalDateValue(property icalProperty, value string) bool {
	form, ok := parseICalDateForm(value)
	if !ok {
		return false
	}
	if declared, present := property.parameters["VALUE"]; present {
		switch strings.ToUpper(strings.TrimSpace(declared)) {
		case "DATE":
			if form != icalDateOnly {
				return false
			}
		case "DATE-TIME":
			if form == icalDateOnly {
				return false
			}
		default:
			return false
		}
	}
	// §3.3.5 makes DATE-TIME the default, so a DATE should say VALUE=DATE. An
	// eight-digit value cannot be read as anything but a DATE, though, and every
	// reader here takes it as one, so a value that leaves VALUE out is admitted.
	// §3.2.19's MUST NOT on a TZID qualifying a DATE binds the producer: on a
	// DATE the parameter places nothing, every reader ignores it, and the
	// write path drops it (tzidRewriteLineEdit), so Exchange's events that
	// carry one are kept. A UTC value names its own zone.
	if _, zoned := property.parameters["TZID"]; zoned && form == icalUTCDateTime {
		return false
	}
	return true
}

// icalInstants resolves one already-validated value to the instant the limits
// are compared against. A TZID is read as zonedWallInstant reads it, as the
// report matcher and the stored columns read it; a value in a zone neither the
// object's definition nor the host can place is refused. Other values use the
// shared DATE/DATE-TIME parser.
func icalInstants(root *icalNode, property icalProperty, value string) ([]time.Time, bool) {
	if tzid := strings.TrimSpace(property.parameters["TZID"]); tzid != "" && len(strings.TrimSpace(value)) != len(ical.DateLayout) {
		wall, err := ical.ParseDateTime(value)
		if err != nil {
			return nil, false
		}
		observances, _ := submittedTimezoneObservances(root, tzid)
		instant, ok := zonedWallInstant(observances, tzid, wall)
		if !ok {
			return nil, false
		}
		return []time.Time{instant}, true
	}
	parsed, ok := ical.ParsePropertyDateTimeLocal(property.keyPart, value)
	if !ok {
		return nil, false
	}
	return []time.Time{parsed}, true
}

// zonedWallInstant resolves a wall clock in the zone tzid names, whose
// definition in the object is observances, or nil when it ships none that can
// be read: through that definition, which RFC 4791 §4.1 makes authoritative,
// where it can place the wall clock; else, when tzid names UTC itself in any
// case (ical.UTCName), as that wall clock already in UTC, which is what the
// write path rewrites such a value to and what a row the rewrite left as
// stored, or one a 1.1.x release stored, still names; else through the host's
// zone of that name, as ical.ObjectTimes resolves it for the stored columns.
// ok is false when none of those can. This is the one reader every caller in
// this package and time_range.go's report matcher shares, so a submitted
// object and a stored row agree on what such a name places.
func zonedWallInstant(observances *ical.IndexedTimezoneObservances, tzid string, wall time.Time) (time.Time, bool) {
	if offset, ok := observanceOffsetAtWall(observances, wall); ok {
		return wall.Add(-offset).UTC(), true
	}
	if ical.UTCName(tzid) {
		return wall.UTC(), true
	}
	if loc, ok := ical.HostLocation(tzid); ok {
		return ical.WallClockIn(loc, wall).UTC(), true
	}
	return time.Time{}, false
}

// observanceOffsetAtWall resolves the offset a wall-clock reading in a
// submitted zone is read with, per ical.TimezoneObservances.OffsetAtWall.
func observanceOffsetAtWall(observances *ical.IndexedTimezoneObservances, wall time.Time) (time.Duration, bool) {
	return observances.OffsetAtWall(wall, sharedTimezoneOnsets)
}

// observanceOffsetAtInstant resolves the offset in force at an absolute
// instant, per ical.TimezoneObservances.OffsetAtInstant.
func observanceOffsetAtInstant(observances *ical.IndexedTimezoneObservances, instant time.Time) (time.Duration, bool) {
	return observances.OffsetAtInstant(instant, sharedTimezoneOnsets)
}

func icalDateList(root *icalNode, property icalProperty) ([]time.Time, bool) {
	parts := strings.Split(property.value, ",")
	instants := make([]time.Time, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if !validICalDateValue(property, part) {
			return nil, false
		}
		parsed, ok := icalInstants(root, property, part)
		if !ok {
			return nil, false
		}
		instants = append(instants, parsed...)
	}
	return instants, true
}

// icalPeriodList reads an RFC 5545 §3.3.9 PERIOD list: each period is an explicit
// pair of date-times or a start and a duration. utcOnly is set for the properties
// whose definition fixes the period in UTC rather than letting a TZID place it.
func icalPeriodList(root *icalNode, property icalProperty, utcOnly bool) ([]time.Time, bool) {
	validStart := func(value string) bool {
		form, ok := parseICalDateForm(value)
		if !ok || form == icalDateOnly {
			return false
		}
		if utcOnly {
			_, zoned := property.parameters["TZID"]
			return form == icalUTCDateTime && !zoned
		}
		_, zoned := property.parameters["TZID"]
		return !zoned || form == icalFloatingDateTime
	}

	parts := strings.Split(property.value, ",")
	instants := make([]time.Time, 0, len(parts))
	for _, part := range parts {
		start, end, found := strings.Cut(strings.TrimSpace(part), "/")
		if !found || !validStart(start) {
			return nil, false
		}
		parsed, ok := icalInstants(root, property, start)
		if !ok || len(parsed) != 1 {
			return nil, false
		}
		instants = append(instants, parsed...)
		if _, isDate := parseICalDateForm(end); isDate {
			if !validStart(end) {
				return nil, false
			}
			parsedEnd, ok := icalInstants(root, property, end)
			if !ok || len(parsedEnd) != 1 || !parsedEnd[0].After(parsed[0]) {
				return nil, false
			}
			instants = append(instants, parsedEnd...)
			continue
		}
		if duration, ok := ical.ParseDuration(end); !ok || duration <= 0 {
			return nil, false
		}
	}
	return instants, true
}

// icalTriggerValue reads the two RFC 5545 §3.8.6.3 spellings of a TRIGGER: a
// duration relative to the enclosing component, which carries no date, or the
// absolute form, which must be a date with UTC time.
func icalTriggerValue(root *icalNode, property icalProperty) ([]time.Time, bool) {
	if strings.EqualFold(property.parameters["VALUE"], "DATE-TIME") {
		form, ok := parseICalDateForm(property.value)
		if !ok || form != icalUTCDateTime {
			return nil, false
		}
		return icalInstants(root, property, property.value)
	}
	if _, present := property.parameters["RELATED"]; present {
		if _, ok := ical.ParseDuration(property.value); !ok {
			return nil, false
		}
		return nil, true
	}
	if _, ok := ical.ParseDuration(property.value); ok {
		return nil, true
	}
	return nil, false
}
