package dav

import (
	"encoding/xml"
	"io"
	"slices"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

// scheduledComponentTypes are the component types a CalCard calendar object
// resource may carry as its single §4.1 component type. VTIMEZONE is excluded
// deliberately: §5.2.3 admits a VTIMEZONE-only resource only from a server that
// stores one, and CalCard advertises no such support.
var scheduledComponentTypes = map[string]struct{}{
	"VEVENT": {}, "VTODO": {}, "VJOURNAL": {}, "VFREEBUSY": {},
}

// icalComponentRules is the RFC 5545 §3.6 content model of one component: the
// properties it requires, the standard properties it admits, those that may not
// repeat, and the components it may contain. A property name outside `allowed`
// is refused only when it is a standard one, so the non-standard properties
// §5.3.3 requires CalCard to store and return pass through untouched.
//
// The model is RFC 5545's where departing from it would change an answer, and
// what calendar applications write where it would not. DTSTAMP is not required,
// since nothing the server answers reads it; requiredPropertyEdits
// adds it to an accepted object that lacks it. A scheduling component holds a
// property to one exactly when the server reads that property to answer: to
// identify the component (UID, RECURRENCE-ID), to place it in time (DTSTART,
// DTEND, DUE, DURATION, RRULE, and the COMPLETED and CREATED RFC 4791 §9.9
// places a VTODO by), or to decide whether that time is busy or there at all
// (STATUS, which free-busy and the recurrence expansion read, and an event's
// TRANSP). A second one would leave the matcher, the free-busy report and the
// recurrence expansion free to read different ones, while a second DESCRIPTION
// or SUMMARY changes nothing they answer. VCALENDAR, VTIMEZONE and its
// observances, and VALARM keep the limits RFC 5545 and RFC 9074 set.
type icalComponentRules struct {
	required []string
	once     []string
	allowed  icalNameSet
	children icalNameSet
}

// icalNameSet is a set of uppercase iCalendar component or property names.
type icalNameSet map[string]struct{}

func (s icalNameSet) contains(name string) bool {
	_, ok := s[name]
	return ok
}

func nameSet(names ...string) icalNameSet {
	set := make(icalNameSet, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}
	return set
}

var icalObjectComponentRules = map[string]icalComponentRules{
	// Nothing the server answers reads PRODID, so like DTSTAMP it is not
	// required, and validateCalendarObject decides VERSION itself;
	// requiredPropertyEdits adds either to an accepted object that
	// lacks it. RFC 7986 §4 adds the properties of the calendar as a whole.
	// Those RFC 5545 defines are admitted here: UID, which names the calendar
	// an object came from rather than the resource -- the RFC 4791 §4.1 UID of
	// a resource is its components' -- URL and LAST-MODIFIED once each, and
	// DESCRIPTION and CATEGORIES. NAME, COLOR, SOURCE, REFRESH-INTERVAL and
	// IMAGE are names RFC 5545 leaves to extensions, which pass as written.
	"VCALENDAR": {
		once: []string{"PRODID", "VERSION", "CALSCALE", "METHOD", "UID", "LAST-MODIFIED", "URL"},
		allowed: nameSet("PRODID", "VERSION", "CALSCALE", "METHOD", "UID", "LAST-MODIFIED", "URL",
			"DESCRIPTION", "CATEGORIES"),
		children: nameSet("VEVENT", "VTODO", "VJOURNAL", "VFREEBUSY", "VTIMEZONE"),
	},
	// §3.6.1: DTSTART is required because a calendar object resource may not
	// specify METHOD (RFC 4791 §4.1), which is the only thing that relaxes it.
	"VEVENT": {
		required: []string{"UID", "DTSTART"},
		once:     []string{"UID", "DTSTART", "DTEND", "DURATION", "RECURRENCE-ID", "RRULE", "STATUS", "TRANSP"},
		allowed: nameSet("UID", "DTSTAMP", "DTSTART", "CLASS", "CREATED", "DESCRIPTION", "GEO",
			"LAST-MODIFIED", "LOCATION", "ORGANIZER", "PRIORITY", "SEQUENCE", "STATUS",
			"SUMMARY", "TRANSP", "URL", "RECURRENCE-ID", "RRULE", "DTEND", "DURATION",
			"ATTACH", "ATTENDEE", "CATEGORIES", "COMMENT", "CONTACT", "EXDATE",
			"REQUEST-STATUS", "RELATED-TO", "RESOURCES", "RDATE"),
		children: nameSet("VALARM"),
	},
	// Some task applications write DTEND on a VTODO. §9.9 places a VTODO by
	// DTSTART, DUE and DURATION alone, so it is stored and read by nothing.
	"VTODO": {
		required: []string{"UID"},
		once: []string{"UID", "DTSTART", "DUE", "DURATION", "RECURRENCE-ID", "RRULE", "STATUS",
			"COMPLETED", "CREATED"},
		allowed: nameSet("UID", "DTSTAMP", "CLASS", "COMPLETED", "CREATED", "DESCRIPTION",
			"DTSTART", "GEO", "LAST-MODIFIED", "LOCATION", "ORGANIZER", "PERCENT-COMPLETE",
			"PRIORITY", "RECURRENCE-ID", "SEQUENCE", "STATUS", "SUMMARY", "URL", "RRULE",
			"DUE", "DURATION", "ATTACH", "ATTENDEE", "CATEGORIES", "COMMENT", "CONTACT",
			"EXDATE", "REQUEST-STATUS", "RELATED-TO", "RESOURCES", "RDATE", "DTEND"),
		children: nameSet("VALARM"),
	},
	"VJOURNAL": {
		required: []string{"UID"},
		once:     []string{"UID", "DTSTART", "RECURRENCE-ID", "RRULE", "STATUS"},
		allowed: nameSet("UID", "DTSTAMP", "CLASS", "CREATED", "DESCRIPTION", "DTSTART",
			"LAST-MODIFIED", "ORGANIZER", "RECURRENCE-ID", "SEQUENCE", "STATUS", "SUMMARY",
			"URL", "RRULE", "ATTACH", "ATTENDEE", "CATEGORIES", "COMMENT", "CONTACT",
			"EXDATE", "RELATED-TO", "RDATE", "REQUEST-STATUS"),
	},
	"VFREEBUSY": {
		required: []string{"UID"},
		once:     []string{"UID", "DTSTART", "DTEND"},
		allowed: nameSet("UID", "DTSTAMP", "CONTACT", "DTSTART", "DTEND", "ORGANIZER", "URL",
			"ATTENDEE", "COMMENT", "FREEBUSY", "REQUEST-STATUS"),
	},
	"VTIMEZONE": {
		required: []string{"TZID"},
		once:     []string{"TZID", "LAST-MODIFIED", "TZURL"},
		allowed:  nameSet("TZID", "LAST-MODIFIED", "TZURL"),
		children: nameSet("STANDARD", "DAYLIGHT"),
	},
	"STANDARD": {
		required: []string{"DTSTART", "TZOFFSETFROM", "TZOFFSETTO"},
		once:     []string{"DTSTART", "TZOFFSETFROM", "TZOFFSETTO", "RRULE"},
		allowed:  nameSet("DTSTART", "TZOFFSETFROM", "TZOFFSETTO", "RRULE", "COMMENT", "RDATE", "TZNAME"),
	},
	"DAYLIGHT": {
		required: []string{"DTSTART", "TZOFFSETFROM", "TZOFFSETTO"},
		once:     []string{"DTSTART", "TZOFFSETFROM", "TZOFFSETTO", "RRULE"},
		allowed:  nameSet("DTSTART", "TZOFFSETFROM", "TZOFFSETTO", "RRULE", "COMMENT", "RDATE", "TZNAME"),
	},
	"VALARM": {
		required: []string{"ACTION", "TRIGGER"},
		once: []string{"ACTION", "TRIGGER", "DURATION", "REPEAT", "DESCRIPTION", "SUMMARY",
			"UID", "ACKNOWLEDGED", "PROXIMITY"},
		allowed: nameSet("ACTION", "TRIGGER", "DURATION", "REPEAT", "ATTACH", "DESCRIPTION", "SUMMARY", "ATTENDEE",
			"UID", "RELATED-TO", "ACKNOWLEDGED", "PROXIMITY"),
	},
}

// alarmExtensionProperties are the properties RFC 9074 adds to every VALARM
// whatever its ACTION. Apple Calendar writes UID on each alarm it saves.
var alarmExtensionProperties = nameSet("UID", "RELATED-TO", "ACKNOWLEDGED", "PROXIMITY")

// nonStandardICalendarName reports whether name is one RFC 5545 §3.8.8.2 leaves
// to implementations, which the server stores and returns rather than judges.
func nonStandardICalendarName(name string) bool {
	return strings.HasPrefix(name, "X-") && validICalendarToken(name)
}

// rfc5545Components are the components RFC 5545 defines, each of which its
// content model places.
var rfc5545Components = nameSet("VCALENDAR", "VEVENT", "VTODO", "VJOURNAL", "VFREEBUSY",
	"VTIMEZONE", "STANDARD", "DAYLIGHT", "VALARM")

// extensionComponentName reports whether name is a component RFC 5545 leaves
// to extensions: an x-comp, or an iana-comp such as RFC 9073's PARTICIPANT,
// VLOCATION and VRESOURCE or RFC 10051's VSTATUS. §3.4 has applications ignore
// one they do not recognise, and RFC 4791 §5.3.3 has the server store it as
// sent, so beneath a component it is neither judged nor refused.
func extensionComponentName(name string) bool {
	return validICalendarToken(name) && !rfc5545Components.contains(name)
}

func isTopLevelComponentType(componentType string) bool {
	switch componentType {
	case "VEVENT", "VTODO", "VJOURNAL", "VFREEBUSY":
		return true
	default:
		return nonStandardICalendarName(componentType)
	}
}

// parseSupportedComponentSet reads the CALDAV:comp children of a
// supported-calendar-component-set value. RFC 4791 §5.2.3 defines the content
// model as one or more empty CALDAV:comp elements carrying a name attribute, so
// anything else is rejected.
func parseSupportedComponentSet(innerXML string) ([]string, bool) {
	decoder := xml.NewDecoder(strings.NewReader("<set>" + innerXML + "</set>"))
	var names []string
	depth := 0
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, false
		}
		switch token := token.(type) {
		case xml.StartElement:
			depth++
			if depth == 1 {
				continue
			}
			if depth > 2 || token.Name.Space != "urn:ietf:params:xml:ns:caldav" || token.Name.Local != "comp" {
				return nil, false
			}
			name := ""
			for _, attr := range token.Attr {
				if attr.Name.Local == "name" && attr.Name.Space == "" {
					name = strings.ToUpper(strings.TrimSpace(attr.Value))
				}
			}
			if name == "" || !isSupportableCalendarComponent(name) {
				return nil, false
			}
			names = append(names, name)
		case xml.EndElement:
			depth--
		case xml.CharData:
			if depth >= 1 && strings.TrimSpace(string(token)) != "" {
				return nil, false
			}
		}
	}
	if len(names) == 0 {
		return nil, false
	}
	return names, true
}

// isSupportableCalendarComponent reports whether CalCard can store calendar
// object resources of the named component type. A collection cannot restrict
// itself to a type the server does not implement.
func isSupportableCalendarComponent(name string) bool {
	return slices.Contains(store.DefaultSupportedCalendarComponents, name) || nonStandardICalendarName(name)
}
