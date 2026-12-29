package dav

import (
	"context"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// applyCalendarFilter keeps the events a CALDAV:filter matches, resolving
// floating values through zone, which RFC 4791 §7.3 orders ahead of UTC. A
// recurring resource can take milliseconds to judge, so the request is checked
// before each one: a client that gave up on a large collection stops the work
// rather than leaving it to run to the end unread. pool is the request's
// recurrence and observance budget; once it is spent the remaining resources
// are kept without being judged.
func applyCalendarFilter(ctx context.Context, events []store.Event, filter *calFilter, zone floatingZone, pool *ical.RequestWork) ([]store.Event, error) {
	if filter == nil {
		return events, nil
	}

	var filtered []store.Event
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		keep, err := calendarFilterKeeps(event, filter, zone, pool)
		if err != nil {
			return nil, err
		}
		if keep {
			filtered = append(filtered, event)
		}
	}
	return filtered, nil
}

// calendarFilterKeeps is applyCalendarFilter's verdict on one event.
func calendarFilterKeeps(event store.Event, filter *calFilter, zone floatingZone, pool *ical.RequestWork) (bool, error) {
	if filter == nil || pool.Exhausted() {
		// The request's recurrence work is spent, so no further walk or
		// zone listing can be afforded. The resource is kept unevaluated,
		// as one whose expansion ran out of work is, which costs a client
		// a fetch where leaving it out would cost the client the resource.
		return true, nil
	}
	matched, err := matchEventFilter(event, filter, zone, pool)
	if err != nil {
		return false, err
	}
	// A verdict reached while the work ran out is not one: the zones it
	// was read through could not be followed.
	return matched || pool.Exhausted(), nil
}

// calendarFilterNeedsBody reports whether judging a resource by filter takes
// its stored object. The bare VCALENDAR comp-filter matches every calendar
// object resource -- the root of every object read is its VCALENDAR, and one
// holding none is kept, as matchEventFilter keeps it -- so a report narrows
// by it without reading any.
func calendarFilterNeedsBody(filter *calFilter) bool {
	if filter == nil {
		return false
	}
	root := filter.CompFilter
	if root.IsNotDefined != nil || root.TimeRange != nil || len(root.CompFilter) > 0 || len(root.PropFilter) > 0 {
		return true
	}
	return root.Name != "" && asciiCasemapFold(root.Name) != "VCALENDAR"
}

// matchEventFilter applies one CALDAV:filter to a calendar object resource,
// and returns the error a recurrence expansion hit while judging the object,
// which a report answers instead of a result built from a partial instance
// set. RFC 4791 §9.7 scopes each filter element to a component, a property of
// that component, or a parameter of that property, so matching runs over the
// parsed tree rather than over the object's text: a substring search cannot
// tell a SUMMARY value from a DESCRIPTION that quotes one.
//
// An object holding no VCALENDAR to match against is kept. GET and
// sync-collection still list it, and a sync client reconciling against a
// calendar-query result deletes what the result leaves out: reporting a
// resource the filter would not have selected costs the client a fetch, while
// leaving it out costs the client the resource.
func matchEventFilter(event store.Event, filter *calFilter, zone floatingZone, pool *ical.RequestWork) (bool, error) {
	matcher, ok := newEventTimeRangeMatcher(event, zone, pool)
	if !ok {
		return true, nil
	}
	matched := matcherMatchesFilter(matcher, filter)
	return matched, *matcher.expansionError
}

// newEventTimeRangeMatcher parses one stored object so the filter walk, the
// §9.9 time-range test and the free-busy period derivation can share a single
// parse. It reads the object as parseStoredICalendarObject does, so ok is false
// only when there is no VCALENDAR to read; the matcher is then returned with no
// tree for a caller to judge by. pool, when set, is the request-wide budget
// the matcher's evaluation draws on besides its own per-evaluation cap.
func newEventTimeRangeMatcher(event store.Event, zone floatingZone, pool *ical.RequestWork) (calendarTimeRangeMatcher, bool) {
	root, err := parseStoredICalendarObject(event.RawICAL)
	if err != nil {
		return newCalendarTimeRangeMatcher(event.RawICAL, nil, zone).withPool(pool), false
	}
	return newCalendarTimeRangeMatcher(event.RawICAL, root, zone).withPool(pool), true
}

// matcherMatchesFilter is matchEventFilter over an object already parsed.
func matcherMatchesFilter(matcher calendarTimeRangeMatcher, filter *calFilter) bool {
	// RFC 4791 §9.7.1: the outermost comp-filter is scoped to the calendar
	// object resource itself.
	return matchesCompFilter(matcher, nil, []*icalNode{matcher.root}, &filter.CompFilter)
}

// matchesCompFilter applies one CALDAV:comp-filter to the components it is
// scoped to: the calendar object at the filter root, and the children of the
// enclosing component when nested. An empty filter matches the component's
// existence and every child filter is conjunctive (RFC 4791 §9.7.1). parent is
// the component holding candidates, which a VALARM time-range needs to resolve
// a relative TRIGGER against.
func matchesCompFilter(matcher calendarTimeRangeMatcher, parent *icalNode, candidates []*icalNode, filter *compFilter) bool {
	want := asciiCasemapFold(filter.Name)
	defined := false
	for _, node := range candidates {
		if want != "" && node.name != want {
			continue
		}
		defined = true
		if filter.IsNotDefined != nil {
			return false
		}
		if compFilterBodyMatches(matcher, parent, node, filter) {
			return true
		}
	}
	if filter.IsNotDefined != nil {
		return !defined
	}
	return false
}

func compFilterBodyMatches(matcher calendarTimeRangeMatcher, parent, node *icalNode, filter *compFilter) bool {
	// Properties come first: text the component does not hold settles the filter
	// without expanding its recurrence set.
	for i := range filter.PropFilter {
		if !matchesPropFilter(matcher, parent, node, &filter.PropFilter[i]) {
			return false
		}
	}
	if filter.TimeRange != nil {
		start, end, ok := calendarTimeRangeBounds(filter.TimeRange)
		if !ok {
			return false
		}
		// Time-range alone asks whether any instance of the set reaches the
		// range; with conditions on content beside it, or scoped to an alarm,
		// which is content of its instance, only an instance node describes
		// answers for node.
		inRange := matcher.componentSetInTimeRange
		if node.name == "VALARM" || len(filter.PropFilter) > 0 || len(filter.CompFilter) > 0 {
			inRange = matcher.describedSetInTimeRange
		}
		if !inRange(node, parent, start, end) {
			return false
		}
	}
	for i := range filter.CompFilter {
		if !matchesCompFilter(matcher, node, node.children, &filter.CompFilter[i]) {
			return false
		}
	}
	return true
}

// matchesPropFilter applies one CALDAV:prop-filter to the named property of the
// enclosing component. An empty filter matches the property's existence, and
// its time-range or text-match result is conjoined with every param-filter
// (RFC 4791 §9.7.2). parent is the component holding node, which a time-range
// needs to find the recurrence set an effective property value moves with.
func matchesPropFilter(matcher calendarTimeRangeMatcher, parent, node *icalNode, filter *propFilter) bool {
	want := asciiCasemapFold(filter.Name)
	defined := false
	for i := range node.properties {
		property := &node.properties[i]
		if property.name != want {
			continue
		}
		defined = true
		if filter.IsNotDefined != nil {
			return false
		}
		if propFilterBodyMatches(matcher, parent, node, property, filter) {
			return true
		}
	}
	if filter.IsNotDefined != nil {
		return !defined
	}
	if !defined && filter.TimeRange != nil && len(filter.ParamFilter) == 0 {
		// RFC 4791 §9.9 closes by directing the test at the effective DTEND of a
		// VEVENT carrying DURATION instead of one, and at the effective DUE of a
		// VTODO in the same shape. Only a time-range reads such a value: an
		// inferred property has no parameters for a param-filter to match, and
		// §9.7.4's is-not-defined asks whether the component spells the property,
		// which it still does not.
		start, end, ok := calendarTimeRangeBounds(filter.TimeRange)
		return ok && matcher.inferredPropertyInTimeRange(filter.Name, node, parent, start, end)
	}
	return false
}

func propFilterBodyMatches(matcher calendarTimeRangeMatcher, parent, node *icalNode, property *icalProperty, filter *propFilter) bool {
	if filter.TextMatch != nil && !matchesCalendarText(calendarTextMatchValue(property), filter.TextMatch) {
		return false
	}
	if filter.TimeRange != nil {
		start, end, ok := calendarTimeRangeBounds(filter.TimeRange)
		if !ok {
			return false
		}
		if !matcher.propertyInTimeRange(*property, node, parent, start, end) {
			return false
		}
	}
	for i := range filter.ParamFilter {
		if !matchesParamFilter(property, &filter.ParamFilter[i]) {
			return false
		}
	}
	return true
}

var calendarTextProperties = nameSet(
	"ACTION", "CALSCALE", "CATEGORIES", "CLASS", "COMMENT", "CONTACT", "DESCRIPTION",
	"LOCATION", "METHOD", "PRODID", "RELATED-TO", "REQUEST-STATUS", "RESOURCES",
	"STATUS", "SUMMARY", "TRANSP", "TZID", "TZNAME", "UID", "VERSION",
)

func calendarTextMatchValue(property *icalProperty) string {
	if valueType, explicit := property.parameters["VALUE"]; explicit {
		if strings.EqualFold(valueType, "TEXT") {
			return ical.UnescapeText(property.value)
		}
		return property.value
	}
	if calendarTextProperties.contains(property.name) {
		return ical.UnescapeText(property.value)
	}
	if !knownICalendarProperties.contains(property.name) {
		return ical.UnescapeText(property.value)
	}
	return property.value
}

// matchesParamFilter applies one CALDAV:param-filter to the named parameter of
// the enclosing property. An empty filter matches the parameter's existence and
// an optional text-match matches its value (RFC 4791 §9.7.3).
func matchesParamFilter(property *icalProperty, filter *paramFilter) bool {
	value, defined := property.parameters[asciiCasemapFold(filter.Name)]
	if filter.IsNotDefined != nil {
		return !defined
	}
	if !defined {
		return false
	}
	if filter.TextMatch != nil {
		return matchesCalendarText(value, filter.TextMatch)
	}
	return true
}

// matchesCalendarText applies one CALDAV:text-match to the single value it is
// scoped to: a substring test under the named collation, inverted when
// negate-condition is "yes" (RFC 4791 §9.7.5).
func matchesCalendarText(value string, match *textMatch) bool {
	fold, ok := calendarCollationFolder(match.Collation)
	if !ok {
		return false
	}
	matched := strings.Contains(fold(value), fold(match.Text))
	if match.NegateCondition == "yes" {
		return !matched
	}
	return matched
}
