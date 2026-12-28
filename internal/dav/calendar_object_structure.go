package dav

import (
	"strconv"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/calobject"
	"github.com/jw6ventures/calcard/internal/ical"
)

// validateCalendarObject applies the RFC 4791 §5.3.2.1 preconditions a submitted
// calendar object resource must satisfy before it is stored, in the order the
// §4.1 restrictions and the RFC 5545 content model depend on one another. A nil
// result means the object may be stored as far as its own content is concerned;
// the collection-scoped preconditions stay with the caller, which is the only
// place the target collection is known.
func validateCalendarObject(root *icalNode) *calendarObjectFault {
	// §4.1: the METHOD property makes the object a scheduling message rather
	// than a calendar object resource, whatever else it carries.
	if root.count("METHOD") > 0 {
		return invalidCalendarObjectResource().withCause(calobject.ErrSchedulingMessage)
	}
	// VERSION is how vCalendar 1.0, a different format, is told from
	// iCalendar, so an object needing a version other than 2.0 is refused.
	// §3.7.4 lets VERSION name the minimum and maximum versions an object
	// needs as "minver;maxver", and only a maximum of 2.0 is iCalendar. An
	// object that leaves VERSION out is read as iCalendar: scripts write such
	// objects, and no other format starts with BEGIN:VCALENDAR without saying
	// which it is.
	if version, present := root.first("VERSION"); present && !iCalendarVersion(version.value) {
		return invalidCalendarData()
	}
	if calscale := strings.TrimSpace(root.value("CALSCALE")); calscale != "" && !strings.EqualFold(calscale, "GREGORIAN") {
		return invalidCalendarData()
	}

	scheduled, fault := partitionComponents(root)
	if fault != nil {
		return fault
	}
	if len(scheduled) == 0 {
		// A body carrying only VTIMEZONE components is well-formed iCalendar but
		// is the VTIMEZONE-only resource §5.2.3 lets CalCard decline; a body
		// carrying no component at all is not iCalendar (RFC 5545 §3.4).
		if root.childCount("VTIMEZONE") > 0 {
			return forbiddenFault(conditionSupportedCalendarComponent)
		}
		return invalidCalendarData()
	}
	// §4.1: one type of calendar component per resource, VTIMEZONE excepted.
	for _, component := range scheduled[1:] {
		if component.name != scheduled[0].name {
			return invalidCalendarObjectResource()
		}
	}
	if fault := validateRecurrenceSet(scheduled); fault != nil {
		return fault
	}
	if fault := validateTimezoneReferences(root); fault != nil {
		return fault
	}
	if fault := validateComponentContentModel(root); fault != nil {
		return fault
	}
	if fault := validateComponentDateRelationships(root); fault != nil {
		return fault
	}
	if fault := validateCalendarObjectDateValues(root); fault != nil {
		return fault
	}
	return validateRecurrenceIdentities(root, scheduled)
}

// partitionComponents returns root's §4.1 calendar components, or, when it has
// none, its X- components: an X- component beside calendar components is an
// extension the object carries (RFC 5545 §3.4), not a second §4.1 component
// type, so only an object of nothing else is judged by it.
func partitionComponents(root *icalNode) (scheduled []*icalNode, fault *calendarObjectFault) {
	var extensions []*icalNode
	for _, child := range root.children {
		if !rfc5545Components.contains(child.name) && !nonStandardICalendarName(child.name) {
			return nil, forbiddenFault(conditionSupportedCalendarComponent)
		}
		if scheduledComponentTypes.contains(child.name) {
			scheduled = append(scheduled, child)
		} else if nonStandardICalendarName(child.name) {
			extensions = append(extensions, child)
		}
	}
	if len(scheduled) == 0 {
		scheduled = extensions
	}
	return scheduled, nil
}

// iCalendarVersion reports whether value, a VERSION, admits iCalendar 2.0:
// "2.0", or RFC 5545 §3.7.4's "minver;maxver" with a maximum of 2.0 and a
// minimum no later than it.
func iCalendarVersion(value string) bool {
	minimum, maximum, ranged := strings.Cut(value, ";")
	if !ranged {
		return strings.TrimSpace(value) == ical.Version
	}
	least, err := strconv.ParseFloat(strings.TrimSpace(minimum), 64)
	return strings.TrimSpace(maximum) == ical.Version && err == nil && least >= 0 && least <= 2.0
}

// validateRecurrenceSet applies the §4.1 rules binding the components of one
// calendar object resource together: every component carries exactly one UID,
// they all carry the same one, and they form a single recurrence set — at most
// one component without a RECURRENCE-ID, and no two overrides for the same
// instance. An object carrying overrides but no master is accepted: §4.1 makes
// that shape valid, and CALDAV:valid-calendar-object-resource admits rejection
// only for the restrictions §4.1 states.
func validateRecurrenceSet(scheduled []*icalNode) *calendarObjectFault {
	uid := ""
	masters := 0
	overrides := make(map[string]struct{}, len(scheduled))
	for _, component := range scheduled {
		switch component.count("UID") {
		case 1:
		case 0:
			return invalidCalendarObjectResource()
		default:
			return invalidCalendarData()
		}
		value := strings.TrimSpace(component.value("UID"))
		if value == "" {
			return invalidCalendarObjectResource()
		}
		if uid == "" {
			uid = value
		} else if value != uid {
			return invalidCalendarObjectResource().withCause(calobject.ErrMultipleUIDs)
		}

		switch component.count("RECURRENCE-ID") {
		case 0:
			masters++
		case 1:
			recurrenceID := strings.TrimSpace(component.value("RECURRENCE-ID"))
			if _, duplicate := overrides[recurrenceID]; duplicate {
				return invalidCalendarObjectResource()
			}
			overrides[recurrenceID] = struct{}{}
		default:
			return invalidCalendarData()
		}
	}
	if masters > 1 {
		return invalidCalendarObjectResource()
	}
	return nil
}

// recurrenceIdentitySignature is what RFC 5545 §3.8.4.4 holds a RECURRENCE-ID
// to share with its series' start (seriesStartName): the value type, and
// whether it is a date with local time. The zone a fixed time is written in is
// not part of it, so an override may name its instance in UTC or in another
// zone.
type recurrenceIdentitySignature struct {
	dateOnly bool
	floating bool
}

// validateRecurrenceIdentities applies the RECURRENCE-ID constraints that need
// parsed DATE values and submitted VTIMEZONE definitions. An override must
// have the signature of the recurrence set's start, and two different
// spellings must not resolve to the same original recurrence instance.
func validateRecurrenceIdentities(root *icalNode, scheduled []*icalNode) *calendarObjectFault {
	if len(scheduled) != 0 && nonStandardICalendarName(scheduled[0].name) {
		return nil
	}
	var master *icalNode
	var overrides []icalProperty
	for _, component := range scheduled {
		recurrenceID, isOverride := component.first("RECURRENCE-ID")
		if !isOverride {
			master = component
			continue
		}
		overrides = append(overrides, recurrenceID)
	}
	if len(overrides) == 0 {
		return nil
	}

	reference := overrides[0]
	if master != nil {
		start, ok := master.first(seriesStartName(master))
		if !ok {
			return invalidCalendarData()
		}
		reference = start
	}
	expected, valid := recurrenceSignature(reference)
	if !valid {
		return invalidCalendarData()
	}

	instances := make(map[string]struct{}, len(overrides))
	for _, recurrenceID := range overrides {
		signature, ok := recurrenceSignature(recurrenceID)
		if !ok || signature != expected {
			return invalidCalendarData()
		}
		instants, ok := icalInstants(root, recurrenceID, recurrenceID.value)
		if !ok || len(instants) != 1 {
			return invalidCalendarData()
		}
		identity := instants[0].UTC().Format(time.RFC3339Nano)
		if _, duplicate := instances[identity]; duplicate {
			return invalidCalendarObjectResource()
		}
		instances[identity] = struct{}{}
	}
	return nil
}

func recurrenceSignature(property icalProperty) (recurrenceIdentitySignature, bool) {
	form, ok := parseICalDateForm(property.value)
	if !ok || !validICalDateValue(property, property.value) {
		return recurrenceIdentitySignature{}, false
	}
	return recurrenceIdentitySignature{dateOnly: form == icalDateOnly, floating: floatingLocalTime(property, form)}, true
}

// floatingLocalTime reports whether property, whose value has form, is a date
// with local time (RFC 5545 §3.3.5 FORM #1): a DATE-TIME with neither a "Z"
// nor a TZID.
func floatingLocalTime(property icalProperty, form icalDateForm) bool {
	return form == icalFloatingDateTime && strings.TrimSpace(property.parameters["TZID"]) == ""
}

// validateTimezoneReferences applies the §4.1 rule that a VTIMEZONE component is
// present for each unique TZID parameter value the object uses. A VTIMEZONE the
// object does not reference is left alone: §4.1 constrains the references, not
// the library of definitions a client chooses to ship with them.
//
// A TZID the host's time zone database defines is admitted without one, and
// hostTimezoneEdits stores the host's definition with the object unless the
// name is one of UTC itself (utcTZID). Plenty of clients and scripts name an
// IANA zone and ship no definition, so refusing it would lose the event without
// making any answer more exact. A name neither the object nor the host defines
// places nothing and is refused.
func validateTimezoneReferences(root *icalNode) *calendarObjectFault {
	defined := make(map[string]struct{}, len(root.children))
	for child := range root.timezones() {
		tzid := timezoneID(child)
		if tzid == "" {
			return invalidCalendarData()
		}
		if _, duplicate := defined[tzid]; duplicate {
			return invalidCalendarObjectResource()
		}
		defined[tzid] = struct{}{}
	}
	for child := range root.timezones() {
		defined[timezoneWrittenID(child)] = struct{}{}
	}

	// Each name is looked up once, and the first the host lacks decides.
	missing := walkICalNodes(root, func(node *icalNode) bool {
		if isTimezoneComponent(node.name) {
			return false
		}
		for _, property := range node.properties {
			tzid, ok := property.parameters["TZID"]
			if !ok || dateValuedProperty(property) {
				continue
			}
			tzid = strings.TrimSpace(tzid)
			if _, checked := defined[tzid]; checked {
				continue
			}
			// UTC in any case resolves without a definition of its own
			// (zonedWallInstant): the write path rewrites such a value to
			// its "...Z" form, unless heldUTCTZIDs holds that very name back
			// for an object defining a zone of it away from zero, which is
			// already in defined through the loop above.
			if ical.UTCName(tzid) {
				defined[tzid] = struct{}{}
				continue
			}
			if _, known := ical.HostLocation(tzid); !known {
				return true
			}
			defined[tzid] = struct{}{}
		}
		return false
	})
	if missing {
		return invalidCalendarObjectResource().withCause(calobject.ErrUndefinedTimezone)
	}
	return nil
}

// validateComponentContentModel checks every component against the RFC 5545 §3.6
// model for its type: the sub-components it may contain, the standard properties
// it admits, those it requires, and those that may not repeat.
func validateComponentContentModel(node *icalNode) *calendarObjectFault {
	if extensionComponentName(node.name) {
		return nil
	}
	rules, known := icalObjectComponentRules[node.name]
	if !known {
		return invalidCalendarData()
	}
	for _, name := range rules.required {
		if node.count(name) == 0 {
			return invalidCalendarData()
		}
	}
	for _, name := range rules.once {
		if node.count(name) > 1 {
			return invalidCalendarData()
		}
	}
	for _, property := range node.properties {
		if isTimezoneComponent(node.name) && !validSubmittedTimezoneProperty(node.name, property) {
			return invalidCalendarData()
		}
		if _, ok := rules.allowed[property.name]; ok {
			continue
		}
		if knownICalendarProperties.contains(property.name) {
			return invalidCalendarData()
		}
	}
	if fault := validateComponentPairs(node); fault != nil {
		return fault
	}
	for _, child := range node.children {
		if !rules.children.contains(child.name) && !extensionComponentName(child.name) {
			return invalidCalendarData()
		}
		if fault := validateComponentContentModel(child); fault != nil {
			return fault
		}
	}
	if node.name == "VTIMEZONE" && node.childCount("STANDARD")+node.childCount("DAYLIGHT") == 0 {
		return invalidCalendarData()
	}
	return nil
}

// validatePropertyValues checks the values of node's properties that carry
// constraints of their own.
func validatePropertyValues(node *icalNode) *calendarObjectFault {
	for _, property := range node.properties {
		switch property.name {
		case "DURATION":
			// A zero DURATION is legal and makes an event or task an instant,
			// but an alarm repeating at no interval is not something to deliver.
			duration, ok := ical.ParseDuration(property.value)
			if !ok || duration.Sign() < 0 || (duration.Sign() == 0 && node.name == "VALARM") {
				return invalidCalendarData()
			}
		case "RRULE":
			valid := ical.ValidRecurrenceRule(property.value)
			if isObservance(node.name) {
				valid = validTimezoneRecurrenceRule(property.value, true)
			}
			if _, rscale := ical.RRuleParam(property.value, "RSCALE"); !valid && rscale {
				// RFC 7529 §10: a server without RSCALE support SHOULD say so.
				return forbiddenFault("supported-rscale")
			}
			if !valid {
				return invalidCalendarData()
			}
		case "REPEAT":
			if repeat, err := strconv.Atoi(strings.TrimSpace(property.value)); err != nil || repeat < 0 {
				return invalidCalendarData()
			}
		}
	}
	return nil
}

// validateComponentPairs applies the RFC 5545 rules that bind two properties of
// one component together rather than constraining either on its own.
func validateComponentPairs(node *icalNode) *calendarObjectFault {
	if fault := validatePropertyValues(node); fault != nil {
		return fault
	}
	switch node.name {
	case "VEVENT":
		// §3.6.1: DTEND and DURATION are alternative ways to say the same thing.
		if node.count("DTEND") > 0 && node.count("DURATION") > 0 {
			return invalidCalendarData()
		}
	case "VTODO":
		// §3.6.2: DUE and DURATION are alternatives. RFC 10051 §11.1 drops
		// the rule that DURATION needs a DTSTART, so a task may carry only
		// a DURATION.
		if node.count("DUE") > 0 && node.count("DURATION") > 0 {
			return invalidCalendarData()
		}
	case "VALARM":
		return validateAlarm(node)
	}
	return nil
}

// validateAlarm applies §3.6.6 to a VALARM: DURATION and REPEAT are specified
// together or not at all, and each ACTION requires the properties that carry
// out that action.
func validateAlarm(node *icalNode) *calendarObjectFault {
	if (node.count("DURATION") > 0) != (node.count("REPEAT") > 0) {
		return invalidCalendarData()
	}
	action := strings.ToUpper(strings.TrimSpace(node.value("ACTION")))
	switch action {
	case "DISPLAY":
		// §3.6.6 requires the text to display, but a client that leaves it
		// out still means "remind me", and nothing here reads the text.
		if node.count("DESCRIPTION") > 1 {
			return invalidCalendarData()
		}
	case "EMAIL":
		if node.count("DESCRIPTION") != 1 || node.count("SUMMARY") != 1 || node.count("ATTENDEE") == 0 {
			return invalidCalendarData()
		}
	case "AUDIO":
		if node.count("ATTACH") > 1 {
			return invalidCalendarData()
		}
	}
	if !alarmPropertiesMatchAction(node, action) {
		return invalidCalendarData()
	}
	return nil
}

func alarmPropertiesMatchAction(node *icalNode, action string) bool {
	var allowed icalNameSet
	switch action {
	case "AUDIO":
		allowed = nameSet("ACTION", "TRIGGER", "DURATION", "REPEAT", "ATTACH")
	case "DISPLAY":
		allowed = nameSet("ACTION", "TRIGGER", "DURATION", "REPEAT", "DESCRIPTION")
	case "EMAIL":
		allowed = nameSet("ACTION", "TRIGGER", "DURATION", "REPEAT", "DESCRIPTION", "SUMMARY", "ATTENDEE", "ATTACH")
	default:
		return true
	}
	for _, property := range node.properties {
		if allowed.contains(property.name) || alarmExtensionProperties.contains(property.name) {
			continue
		}
		if knownICalendarProperties.contains(property.name) {
			return false
		}
	}
	return true
}
