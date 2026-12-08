package dav

import (
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
)

func validateCalendarFilterSemantics(filter *calFilter) *reportGrammarFault {
	if filter == nil {
		return nil
	}
	if !strings.EqualFold(filter.CompFilter.Name, "VCALENDAR") {
		return invalidFilter("the root CALDAV:comp-filter must name VCALENDAR")
	}
	return validateCompFilterSemantics(&filter.CompFilter)
}

// validateCompFilterSemantics checks the rules §9.9 adds to the §9.7 content
// model. A nesting no calendar object can satisfy is left alone: §9.7.1 does
// not forbid it, so it matches nothing rather than failing the request.
func validateCompFilterSemantics(filter *compFilter) *reportGrammarFault {
	name := strings.ToUpper(filter.Name)
	if filter.TimeRange != nil {
		if !calendarTimeRangeComponents.contains(name) {
			return invalidFilter("CALDAV:time-range cannot be applied to component %s", name)
		}
		if !validTimeRange(filter.TimeRange) {
			return invalidFilter("CALDAV:comp-filter %s carries an invalid CALDAV:time-range", name)
		}
	}
	for i := range filter.PropFilter {
		property := &filter.PropFilter[i]
		if property.TimeRange == nil {
			continue
		}
		propertyName := strings.ToUpper(property.Name)
		if !calendarTimeRangeProperties.contains(propertyName) {
			return invalidFilter("CALDAV:time-range cannot be applied to property %s", propertyName)
		}
		if !validTimeRange(property.TimeRange) {
			return invalidFilter("CALDAV:prop-filter %s carries an invalid CALDAV:time-range", propertyName)
		}
	}
	for i := range filter.CompFilter {
		if fault := validateCompFilterSemantics(&filter.CompFilter[i]); fault != nil {
			return fault
		}
	}
	return nil
}

// Request-side CALDAV:time-range checks. These judge what the request
// spelled -- the value form RFC 4791 §9.9 requires and the §7.8/§7.9 bounds --
// rather than whether stored data intersects it, which is time_range.go's job.

func validTimeRange(tr *timeRange) bool {
	if tr == nil {
		return true
	}
	_, _, ok := calendarTimeRangeBounds(tr)
	return ok
}

// reportTimeRangeDateLimitFault checks every CALDAV:time-range the request
// carries against the collection's CALDAV:min-date-time and
// CALDAV:max-date-time. RFC 4791 §7.8 and §7.9 bound the *request's* range,
// inclusively at both ends, which is a different rule from the §5.3.2.1
// preconditions bounding stored data. It returns the precondition to answer
// with, or an empty string when every range is within the limits.
//
// Only an attribute the request actually spells is tested: an omitted one means
// an infinity that no finite limit could contain.
func reportTimeRangeDateLimitFault(filter *calFilter, tr *timeRange, calData *calendarDataEl) string {
	minTime, maxTime := ical.DateLimits()
	exceeds := func(instant time.Time) string {
		switch {
		case instant.Before(minTime):
			return conditionMinDateTime
		case instant.After(maxTime):
			return conditionMaxDateTime
		default:
			return ""
		}
	}
	for _, value := range reportTimeRangeValues(filter, tr) {
		instant, ok := parseUTCDateTime(value)
		if !ok {
			// The form is the grammar's to refuse; an unparseable value carries
			// no instant to compare against a limit.
			continue
		}
		if condition := exceeds(instant); condition != "" {
			return condition
		}
	}
	if calData == nil {
		return ""
	}
	// The §9.6.5–§9.6.7 ranges bound the request the same way a CALDAV:time-range
	// does, so the same limits reach them. Both endpoints are required there, so
	// there is no infinity to exempt.
	for _, r := range []*calendarRange{calData.Expand, calData.LimitRecurrenceSet, calData.LimitFreeBusySet} {
		if r == nil {
			continue
		}
		if condition := exceeds(r.Start); condition != "" {
			return condition
		}
		if condition := exceeds(r.End); condition != "" {
			return condition
		}
	}
	return ""
}

func reportTimeRangeValues(filter *calFilter, tr *timeRange) []string {
	var values []string
	appendRange := func(r *timeRange) {
		if r == nil {
			return
		}
		if strings.TrimSpace(r.Start) != "" {
			values = append(values, r.Start)
		}
		if strings.TrimSpace(r.End) != "" {
			values = append(values, r.End)
		}
	}
	appendRange(tr)
	if filter != nil {
		var walk func(*compFilter)
		walk = func(component *compFilter) {
			appendRange(component.TimeRange)
			for i := range component.PropFilter {
				appendRange(component.PropFilter[i].TimeRange)
			}
			for i := range component.CompFilter {
				walk(&component.CompFilter[i])
			}
		}
		walk(&filter.CompFilter)
	}
	return values
}
