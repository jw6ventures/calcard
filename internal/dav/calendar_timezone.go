package dav

import (
	"net/url"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
)

// timezoneID is the zone a VTIMEZONE defines, as ical.TimezoneComponent's
// TZID reads it: its TZID property, unescaped, since that is TEXT (RFC 5545
// §3.8.3.1) and the TZID parameters naming the zone are not (§3.2.19).
func timezoneID(timezone *icalNode) string {
	return ical.UnescapeText(timezoneWrittenID(timezone))
}

// timezoneWrittenID is a VTIMEZONE's TZID property as written, which it also
// defines (ical.TimezoneComponent.Names): a TZID parameter repeating the
// property's escape names it, as some producers write it and as objects were
// stored before the property was unescaped.
func timezoneWrittenID(timezone *icalNode) string {
	return strings.TrimSpace(timezone.value("TZID"))
}

// calendarTimezoneProperties are the standard properties each component of a
// calendar-timezone value admits.
var calendarTimezoneProperties = map[string]icalNameSet{
	"VCALENDAR": nameSet("VERSION", "PRODID", "CALSCALE", "METHOD"),
	"VTIMEZONE": nameSet("TZID", "LAST-MODIFIED", "TZURL"),
	"STANDARD":  nameSet("DTSTART", "TZOFFSETFROM", "TZOFFSETTO", "RRULE", "COMMENT", "RDATE", "TZNAME"),
	"DAYLIGHT":  nameSet("DTSTART", "TZOFFSETFROM", "TZOFFSETTO", "RRULE", "COMMENT", "RDATE", "TZNAME"),
}

func validCalendarTimezoneComponentProperties(component *icalComponent) bool {
	allowed, known := calendarTimezoneProperties[component.name]
	if !known {
		return false
	}

	for name, properties := range component.propertyLines {
		if !allowed.contains(name) {
			if knownICalendarProperties.contains(name) {
				return false
			}
		}
		for _, property := range properties {
			if !validCalendarTimezoneProperty(component.name, property) {
				return false
			}
		}
	}

	switch component.name {
	case "VCALENDAR":
		return atMostOne(component, "CALSCALE", "METHOD")
	case "VTIMEZONE":
		return atMostOne(component, "LAST-MODIFIED", "TZURL")
	case "STANDARD", "DAYLIGHT":
		return atMostOne(component, "RRULE")
	default:
		return false
	}
}

func atMostOne(component *icalComponent, names ...string) bool {
	for _, name := range names {
		if component.properties[name] > 1 {
			return false
		}
	}
	return true
}

func validCalendarTimezoneProperty(componentName string, property icalProperty) bool {
	return validTimezonePropertyParameters(property) && validTimezonePropertyValue(componentName, property)
}

// validSubmittedTimezoneProperty is validCalendarTimezoneProperty for a
// VTIMEZONE a PUT submits with the calendar data it defines times for, where
// refusing the definition loses the object. Its TZNAME and COMMENT text is
// held to no more than a component's SUMMARY is, since neither places a time.
// Its observance rules may end by COUNT: RFC 5545 §3.6.5's UNTIL rule binds
// their producer, and a COUNT still bounds the onsets to a finite set the
// expansion reads.
func validSubmittedTimezoneProperty(componentName string, property icalProperty) bool {
	switch property.name {
	case "TZNAME", "COMMENT":
		return validTimezonePropertyParameters(property)
	case "RRULE":
		return validTimezonePropertyParameters(property) && validTimezoneRecurrenceRule(property.value, true)
	}
	return validCalendarTimezoneProperty(componentName, property)
}

// timezoneParameterAllowance is the standard parameters each property of a
// VTIMEZONE admits; any other property admits none.
var timezoneParameterAllowance = map[string]icalNameSet{
	"DTSTART": nameSet("VALUE"),
	"RDATE":   nameSet("VALUE"),
	"COMMENT": nameSet("ALTREP", "LANGUAGE"),
	"TZNAME":  nameSet("LANGUAGE"),
}

// validTimezonePropertyParameters reports whether property carries none of
// the RFC 5545 parameters its definition does not admit.
func validTimezonePropertyParameters(property icalProperty) bool {
	allowed := timezoneParameterAllowance[property.name]
	for name := range property.parameters {
		if allowed.contains(name) {
			continue
		}
		if knownICalendarParameters.contains(name) {
			return false
		}
	}
	return true
}

// validTimezonePropertyValue reports whether property's value is one its
// definition admits within a VCALENDAR, VTIMEZONE or observance.
func validTimezonePropertyValue(componentName string, property icalProperty) bool {
	switch property.name {
	case "VERSION":
		return componentName == "VCALENDAR" && property.value == ical.Version
	case "PRODID", "TZID":
		return property.value != "" && validICalendarText(property.value)
	case "CALSCALE":
		return strings.EqualFold(property.value, "GREGORIAN")
	case "METHOD":
		return validICalendarToken(property.value)
	case "LAST-MODIFIED":
		return validUTCDateTime(property.value)
	case "TZURL":
		parsed, err := url.ParseRequestURI(property.value)
		return err == nil && parsed.Scheme != ""
	case "DTSTART":
		return validTimezoneDateTimeProperty(property)
	case "TZOFFSETFROM", "TZOFFSETTO":
		return validUTCOffset(property.value)
	case "RRULE":
		return validTimezoneRecurrenceRule(property.value, false)
	case "RDATE":
		return validTimezoneRDate(property)
	case "COMMENT", "TZNAME":
		return validICalendarText(property.value)
	default:
		return validICalendarToken(property.name)
	}
}

func validUTCDateTime(value string) bool {
	form, ok := parseICalDateForm(strings.ToUpper(value))
	return ok && form == icalUTCDateTime
}

func validTimezoneDateTimeProperty(property icalProperty) bool {
	if valueType, ok := property.parameters["VALUE"]; ok && !strings.EqualFold(valueType, "DATE-TIME") {
		return false
	}
	form, ok := parseICalDateForm(property.value)
	return ok && form == icalFloatingDateTime
}

func validTimezoneRDate(property icalProperty) bool {
	if valueType, ok := property.parameters["VALUE"]; ok && !strings.EqualFold(valueType, "DATE-TIME") {
		return false
	}
	values := strings.Split(property.value, ",")
	if len(values) == 0 {
		return false
	}
	for _, value := range values {
		value = strings.TrimSpace(value)
		form, ok := parseICalDateForm(value)
		if value == "" || !ok || form != icalFloatingDateTime {
			return false
		}
	}
	return true
}

// validTimezoneRecurrenceRule reports whether value is an RRULE a VTIMEZONE
// observance may carry. countAllowed admits a COUNT, as a submitted object's
// observances may carry one (validSubmittedTimezoneProperty).
func validTimezoneRecurrenceRule(value string, countAllowed bool) bool {
	parts := ical.RecurrenceRuleParts(value)
	seen := make(map[string]struct{}, len(parts))
	values := make(map[string]string, len(parts))
	for _, part := range parts {
		name, ruleValue, found := strings.Cut(strings.TrimSpace(part), "=")
		name = strings.ToUpper(strings.TrimSpace(name))
		ruleValue = strings.TrimSpace(ruleValue)
		if !found || !validICalendarToken(name) || ruleValue == "" {
			return false
		}
		if _, duplicate := seen[name]; duplicate {
			return false
		}
		seen[name] = struct{}{}
		values[name] = ruleValue
	}

	frequency := strings.ToUpper(values["FREQ"])
	switch frequency {
	case "SECONDLY", "MINUTELY", "HOURLY", "DAILY", "WEEKLY", "MONTHLY", "YEARLY":
	default:
		return false
	}
	// RFC 5545 §3.6.5 requires a time-zone observance with a finite end to
	// express that end with an UTC UNTIL value rather than COUNT.
	if value := values["COUNT"]; value != "" && (!countAllowed || !validPositiveInteger(value)) {
		return false
	}
	if values["COUNT"] != "" && values["UNTIL"] != "" {
		return false
	}
	if value := values["INTERVAL"]; value != "" && !validPositiveInteger(value) {
		return false
	}
	if value := values["UNTIL"]; value != "" && !validUTCDateTime(value) {
		return false
	}
	if value := values["WKST"]; value != "" && !validWeekday(value) {
		return false
	}

	numericLists := []struct {
		name      string
		min       int
		max       int
		allowZero bool
	}{
		{"BYSECOND", 0, 60, true},
		{"BYMINUTE", 0, 59, true},
		{"BYHOUR", 0, 23, true},
		{"BYMONTHDAY", -31, 31, false},
		{"BYYEARDAY", -366, 366, false},
		{"BYWEEKNO", -53, 53, false},
		{"BYMONTH", 1, 12, false},
		{"BYSETPOS", -366, 366, false},
	}
	for _, list := range numericLists {
		if value := values[list.name]; value != "" && !validIntegerList(value, list.min, list.max, list.allowZero) {
			return false
		}
	}
	ordinalWeekday, ok := validWeekdayList(values["BYDAY"])
	if !ok {
		return false
	}

	known := map[string]struct{}{
		"FREQ": {}, "UNTIL": {}, "COUNT": {}, "INTERVAL": {}, "BYSECOND": {},
		"BYMINUTE": {}, "BYHOUR": {}, "BYDAY": {}, "BYMONTHDAY": {},
		"BYYEARDAY": {}, "BYWEEKNO": {}, "BYMONTH": {}, "BYSETPOS": {}, "WKST": {},
	}
	for name := range values {
		if _, ok := known[name]; !ok {
			return false
		}
	}

	if ordinalWeekday && frequency != "MONTHLY" && frequency != "YEARLY" {
		return false
	}
	if ordinalWeekday && frequency == "YEARLY" && values["BYWEEKNO"] != "" {
		return false
	}
	if frequency == "WEEKLY" && values["BYMONTHDAY"] != "" {
		return false
	}
	if (frequency == "DAILY" || frequency == "WEEKLY" || frequency == "MONTHLY") && values["BYYEARDAY"] != "" {
		return false
	}
	if values["BYWEEKNO"] != "" && frequency != "YEARLY" {
		return false
	}
	if values["BYSETPOS"] != "" && !hasOtherByRule(values) {
		return false
	}
	return true
}

func validPositiveInteger(value string) bool {
	positive := false
	for _, char := range value {
		if char < '0' || char > '9' {
			return false
		}
		if char != '0' {
			positive = true
		}
	}
	return value != "" && positive
}

func validIntegerList(value string, minValue, maxValue int, allowZero bool) bool {
	for _, part := range strings.Split(value, ",") {
		parsed, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || parsed < minValue || parsed > maxValue || (!allowZero && parsed == 0) {
			return false
		}
	}
	return true
}

func validWeekdayList(value string) (bool, bool) {
	if value == "" {
		return false, true
	}
	hasOrdinal := false
	for _, part := range strings.Split(value, ",") {
		part = strings.ToUpper(strings.TrimSpace(part))
		if len(part) < 2 || !validWeekday(part[len(part)-2:]) {
			return false, false
		}
		ordinal := part[:len(part)-2]
		if ordinal == "" {
			continue
		}
		value, err := strconv.Atoi(ordinal)
		if err != nil || value == 0 || value < -53 || value > 53 {
			return false, false
		}
		hasOrdinal = true
	}
	return hasOrdinal, true
}

func validWeekday(value string) bool {
	switch strings.ToUpper(value) {
	case "MO", "TU", "WE", "TH", "FR", "SA", "SU":
		return true
	default:
		return false
	}
}

func hasOtherByRule(values map[string]string) bool {
	for _, name := range []string{
		"BYSECOND", "BYMINUTE", "BYHOUR", "BYDAY", "BYMONTHDAY",
		"BYYEARDAY", "BYWEEKNO", "BYMONTH",
	} {
		if values[name] != "" {
			return true
		}
	}
	return false
}

func validICalendarText(value string) bool {
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case ',', ';':
			return false
		case '\\':
			i++
			if i >= len(value) || !strings.ContainsRune(`nN,;\`, rune(value[i])) {
				return false
			}
		default:
			if value[i] < 0x20 && value[i] != '\t' {
				return false
			}
		}
	}
	return true
}

// icalComponent is one open component while a CALDAV:calendar-timezone value is
// being read: the properties it has declared so far and the sub-components it
// has opened, both of which the RFC 5545 content model constrains.
type icalComponent struct {
	name          string
	properties    map[string]int
	propertyLines map[string][]icalProperty
	values        map[string]string
	children      map[string]int
}

func newICalComponent(name string) *icalComponent {
	return &icalComponent{
		name:          name,
		properties:    map[string]int{},
		propertyLines: map[string][]icalProperty{},
		values:        map[string]string{},
		children:      map[string]int{},
	}
}

// validCalendarTimezone reports whether value is what RFC 4791 §5.2.2 and
// §5.3.1.1 (CALDAV:valid-calendar-data) require of a CALDAV:calendar-timezone:
// a valid iCalendar object -- so a VCALENDAR envelope carrying the properties
// RFC 5545 §3.6 makes mandatory, not a bare component -- containing exactly one
// VTIMEZONE built the way §3.6.5 requires. The value is stored and served back
// verbatim, so anything accepted here is what clients later have to parse.
func validCalendarTimezone(value string) bool {
	var stack []*icalComponent
	rootSeen := false
	for _, rawLine := range ical.UnfoldLines(value) {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		upper := strings.ToUpper(line)
		switch {
		case strings.HasPrefix(upper, "BEGIN:"):
			name := strings.TrimSpace(strings.TrimPrefix(upper, "BEGIN:"))
			if !calendarTimezoneAdmitsComponent(stack, name) {
				return false
			}
			if len(stack) == 0 {
				if rootSeen {
					return false
				}
				rootSeen = true
			} else {
				stack[len(stack)-1].children[name]++
			}
			stack = append(stack, newICalComponent(name))
		case strings.HasPrefix(upper, "END:"):
			name := strings.TrimSpace(strings.TrimPrefix(upper, "END:"))
			if len(stack) == 0 || stack[len(stack)-1].name != name {
				return false
			}
			if !completeCalendarTimezoneComponent(stack[len(stack)-1]) {
				return false
			}
			stack = stack[:len(stack)-1]
		default:
			if len(stack) == 0 {
				return false
			}
			property, ok := parseICalProperty(line)
			if !ok {
				return false
			}
			name := property.name
			current := stack[len(stack)-1]
			if current.name == "VCALENDAR" && len(current.children) != 0 {
				return false
			}
			current.properties[name]++
			current.propertyLines[name] = append(current.propertyLines[name], property)
			if _, seen := current.values[name]; !seen {
				current.values[name] = property.value
			}
		}
	}
	return rootSeen && len(stack) == 0
}

// calendarTimezoneAdmitsComponent applies the RFC 5545 content model for the
// only nesting a calendar-timezone value may have: one VCALENDAR holding one
// VTIMEZONE, whose sub-components are STANDARD and DAYLIGHT.
func calendarTimezoneAdmitsComponent(stack []*icalComponent, name string) bool {
	switch len(stack) {
	case 0:
		return name == "VCALENDAR"
	case 1:
		// §5.2.2 admits exactly one VTIMEZONE and nothing else beside it.
		return name == "VTIMEZONE" && stack[0].children["VTIMEZONE"] == 0
	case 2:
		return name == "STANDARD" || name == "DAYLIGHT"
	default:
		return false
	}
}

// completeCalendarTimezoneComponent reports whether a component carries the
// properties and sub-components RFC 5545 §3.6 and §3.6.5 make mandatory for it.
func completeCalendarTimezoneComponent(component *icalComponent) bool {
	if !validCalendarTimezoneComponentProperties(component) {
		return false
	}
	switch component.name {
	case "VCALENDAR":
		// §3.6: VERSION and PRODID are required and occur once each, and §3.7.4
		// fixes the only version this grammar describes.
		if component.properties["VERSION"] != 1 || component.values["VERSION"] != ical.Version {
			return false
		}
		if component.properties["PRODID"] != 1 || component.values["PRODID"] == "" {
			return false
		}
		return component.children["VTIMEZONE"] == 1
	case "VTIMEZONE":
		// §3.6.5: TZID is required and occurs once, and at least one STANDARD or
		// DAYLIGHT sub-component must be present.
		if component.properties["TZID"] != 1 || component.values["TZID"] == "" {
			return false
		}
		return component.children["STANDARD"]+component.children["DAYLIGHT"] > 0
	case "STANDARD", "DAYLIGHT":
		// §3.6.5: each observance declares when it starts and the offsets it
		// moves between, once each.
		for _, required := range []string{"DTSTART", "TZOFFSETFROM", "TZOFFSETTO"} {
			if component.properties[required] != 1 || component.values[required] == "" {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// validUTCOffset admits a submitted UTC-OFFSET value: one the observance reader
// parses, written without the surrounding whitespace that reader reads past in
// stored data.
func validUTCOffset(value string) bool {
	_, ok := ical.ParseUTCOffset(value)
	return ok && strings.TrimSpace(value) == value
}
