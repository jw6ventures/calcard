package dav

import (
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// maxFreeBusyExpandedPeriods bounds the occurrences the recurrence sets of a
// whole free-busy response may be expanded into.
//
// It is deliberately not CALDAV:max-instances. That property bounds what one
// resource may store, and RFC 4791 §5.2.9 measures it over the recurrence set
// rather than over a requested range; an unbounded rule is admitted on the
// instances it generates in a year. A range covering more than a thousand of
// them is an ordinary question about an ordinary "repeats daily, no end date"
// event, and answering it with a failure loses the whole collection's busy time.
//
// What the bound exists for is the range that genuinely holds more occurrences
// than a response can carry: a secondly rule fills a year with thirty million.
// 75 000 is past the 73 414 days from CALDAV:min-date-time to
// CALDAV:max-date-time, so a daily rule answers over any range this server
// stores within.
//
// It is spent across the report rather than per resource because the periods of
// every candidate are held at once to be merged, so the resident cost is their
// sum and a per-resource bound would multiply by the candidate row budget.
const maxFreeBusyExpandedPeriods = 75_000

// maxFreeBusyStoredPeriods bounds the periods the stored VFREEBUSY components
// of a whole free-busy response may contribute. One resource's are bounded by
// the request body limit, but those are held for the merge alongside every
// other candidate's, so without a report-wide bound the candidate row budget
// would multiply them. It is kept apart from the expansion budget so a large
// published VFREEBUSY cannot starve an ordinary recurring event beside it.
const maxFreeBusyStoredPeriods = 75_000

// errFreeBusyStoredPeriodLimit refuses a report whose stored VFREEBUSY periods
// together exceed maxFreeBusyStoredPeriods.
var errFreeBusyStoredPeriodLimit = errors.New("free-busy stored period limit exceeded")

// freeBusyBudget is what remains of a report's period budgets.
type freeBusyBudget struct {
	expandedPeriods int
	storedPeriods   int
}

func newFreeBusyBudget() *freeBusyBudget {
	return &freeBusyBudget{expandedPeriods: maxFreeBusyExpandedPeriods, storedPeriods: maxFreeBusyStoredPeriods}
}

// freeBusyInterval is one published busy period and the FBTYPE it is published
// under. RFC 4791 §7.10 lets periods of different types overlap, so the type is
// carried through the merge rather than resolved at the end.
type freeBusyInterval struct {
	start  time.Time
	end    time.Time
	fbType string
}

// freeBusyBusy is the FBTYPE RFC 5545 §3.2.9 defaults to, which is why the
// parameter is written out only for the other types.
const freeBusyBusy = "BUSY"

func freeBusyTypeParameter(fbType string) string {
	if fbType == "" || fbType == freeBusyBusy {
		return ""
	}
	return ";FBTYPE=" + fbType
}

// freeBusyIntervals is every busy period one calendar object publishes.
// RFC 4791 §7.10 considers a VEVENT that is absent TRANSP or names OPAQUE, plus
// every VFREEBUSY, so an object can contribute through both routes.
//
// budget is what remains of the report's budgets, and what this resource
// spends is taken from it: each occurrence its recurrence set expands into, and
// each stored VFREEBUSY period reaching the range.
func freeBusyIntervals(candidate freeBusyCandidate, rangeStart, rangeEnd time.Time, budget *freeBusyBudget) ([]freeBusyInterval, error) {
	var intervals []freeBusyInterval
	// A recurrence set belongs to the resource rather than to any one of its
	// components, so it is expanded once from the master and each period is then
	// typed by whichever component actually describes the instance it came from.
	//
	// That route requires a master defining a set. Without one -- a resource of
	// overridden instances alone, which §4.1 permits, or a master carrying no
	// recurrence property beside a RECURRENCE-ID sibling -- every VEVENT stands
	// for itself and is typed by itself, which is also what the §9.6.5 expansion
	// returns for the same octets.
	master := recurrenceMasterEvent(candidate.matcher.root)
	if master != nil && ical.EventHasRecurrence(candidate.event.RawICAL) {
		if freeBusyRecurrenceSetPublishes(candidate.matcher.root, master) {
			published, expanded, err := freeBusyEventIntervals(candidate, master, rangeStart, rangeEnd, budget.expandedPeriods)
			if err != nil {
				return nil, err
			}
			budget.expandedPeriods -= expanded
			intervals = append(intervals, published...)
		}
	} else {
		for _, child := range candidate.matcher.root.children {
			if child.name != "VEVENT" {
				continue
			}
			if interval, ok := freeBusyStandaloneEventInterval(candidate, child, rangeStart, rangeEnd); ok {
				intervals = append(intervals, interval)
			}
		}
	}
	for _, child := range candidate.matcher.root.children {
		if child.name != "VFREEBUSY" {
			continue
		}
		stored := freeBusyStoredPeriods(candidate.matcher, child, rangeStart, rangeEnd)
		budget.storedPeriods -= len(stored)
		if budget.storedPeriods < 0 {
			return nil, errFreeBusyStoredPeriodLimit
		}
		intervals = append(intervals, stored...)
	}
	return intervals, nil
}

// freeBusyRecurrenceSetPublishes reports whether any component describing an
// instance of master's recurrence set publishes busy time. When none does --
// the master and every override TRANSP:TRANSPARENT or STATUS:CANCELLED, as
// every generated birthday is -- no instance can publish a period whatever the
// expansion yields, so the set is not expanded and costs the report nothing.
func freeBusyRecurrenceSetPublishes(root, master *icalNode) bool {
	if _, publishes := freeBusyEventType(master); publishes {
		return true
	}
	for _, child := range root.children {
		if child.name != master.name || child.count("RECURRENCE-ID") == 0 {
			continue
		}
		if _, publishes := freeBusyEventType(child); publishes {
			return true
		}
	}
	return false
}

// freeBusyEventType maps a VEVENT's TRANSP and STATUS to the FBTYPE its periods
// carry, per the RFC 4791 §7.10 table. ok is false for a component publishing no
// busy time at all: TRANSP:TRANSPARENT under any status, and STATUS:CANCELLED
// under OPAQUE. Both map to FREE, and this report returns only busy time.
func freeBusyEventType(node *icalNode) (string, bool) {
	if strings.EqualFold(strings.TrimSpace(node.value("TRANSP")), "TRANSPARENT") {
		return "", false
	}
	switch strings.ToUpper(strings.TrimSpace(node.value("STATUS"))) {
	case "CANCELLED":
		return "", false
	case "TENTATIVE":
		return "BUSY-TENTATIVE", true
	default:
		// CONFIRMED, absent, and the x-name row, which §7.10 lets a server
		// answer as BUSY.
		return freeBusyBusy, true
	}
}

// freeBusyEventIntervals derives the periods a resource's VEVENT recurrence set
// occupies, each tagged with the FBTYPE of the component that describes its
// instance. master is the component defining that set, which the caller has
// established does define one.
//
// expanded is the size of the recurrence set that was generated, which is what
// the report's budget is spent on. It is not len(intervals): the components
// describing these instances decide which of them publish busy time, and one
// that publishes none cost the same to expand as one that publishes all.
func freeBusyEventIntervals(candidate freeBusyCandidate, master *icalNode, rangeStart, rangeEnd time.Time, expansionBudget int) (intervals []freeBusyInterval, expanded int, err error) {
	extent, ok := candidate.extent(master)
	if !ok {
		return nil, 0, nil
	}
	// The expansion reads its EXDATEs and RDATEs through the same resolver that
	// placed the start, so an exception still names an occurrence the zone moved.
	periods, err := ical.RecurringBusyPeriods(candidate.event.RawICAL, extent.start, extent.length,
		rangeStart, rangeEnd, expansionBudget, extent.resolve, candidate.matcher.pool)
	if err != nil {
		// Publishing the periods collected so far would report the hours they
		// cover and leave the rest of the range looking free, which is the one
		// answer this report must never give. The refusal is carried up instead.
		return nil, 0, err
	}
	overrides := candidate.matcher.overrideIndex(candidate.matcher.root, master)
	intervals = make([]freeBusyInterval, 0, len(periods))
	for _, period := range periods {
		recurrenceID := period.RecurrenceID
		if recurrenceID.IsZero() {
			recurrenceID = period.Start
		}
		describing := overrides.describing(master, recurrenceID, period.RecurrenceDate)
		fbType, publishes := freeBusyEventType(describing)
		if !publishes {
			continue
		}
		intervals = append(intervals, freeBusyInterval{start: period.Start, end: period.End, fbType: fbType})
	}
	return intervals, len(periods), nil
}

func freeBusyStandaloneEventInterval(candidate freeBusyCandidate, node *icalNode, rangeStart, rangeEnd time.Time) (freeBusyInterval, bool) {
	dtstart, ok := candidate.matcher.dateValue(node, "DTSTART", noShift)
	if !ok {
		return freeBusyInterval{}, false
	}
	end := withStoredDTEndFallback(candidate.matcher, node, candidate.event, dtstart,
		candidate.matcher.eventOccurrenceEnd(node, dtstart, noShift))
	if !periodInTimeRange(dtstart.instant, end, rangeStart, rangeEnd) {
		return freeBusyInterval{}, false
	}
	fbType, publishes := freeBusyEventType(node)
	if !publishes {
		return freeBusyInterval{}, false
	}
	return freeBusyInterval{start: dtstart.instant, end: end, fbType: fbType}, true
}

// freeBusyStoredType is the FBTYPE a stored FREEBUSY property is read under.
// RFC 5545 §3.2.9 admits only a token there and has a type nobody recognizes
// treated as BUSY, which is what any other value is: published as written, one
// holding a delimiter would malform the response, and one padded with spaces
// names no type, FREE included.
func freeBusyStoredType(property icalProperty) string {
	fbType := property.parameters["FBTYPE"]
	if fbType == "" || strings.ContainsFunc(fbType, notICalendarTokenRune) {
		return freeBusyBusy
	}
	return strings.ToUpper(fbType)
}

// notICalendarTokenRune reports whether r is outside the ALPHA, DIGIT and "-"
// an RFC 5545 §3.1 iana-token or x-name is made of.
func notICalendarTokenRune(r rune) bool {
	return !('A' <= r && r <= 'Z' || 'a' <= r && r <= 'z' || '0' <= r && r <= '9' || r == '-')
}

// freeBusyStoredPeriods reads the FREEBUSY properties of a stored VFREEBUSY,
// each under the FBTYPE its own parameter names. RFC 5545 §3.2.9 defaults that
// to BUSY, and FREE names free time, which this report does not publish.
func freeBusyStoredPeriods(matcher calendarTimeRangeMatcher, node *icalNode, rangeStart, rangeEnd time.Time) []freeBusyInterval {
	var intervals []freeBusyInterval
	for _, property := range node.properties {
		if property.name != "FREEBUSY" {
			continue
		}
		fbType := freeBusyStoredType(property)
		if fbType == "FREE" {
			continue
		}
		for _, value := range strings.Split(property.value, ",") {
			start, end, ok := matcher.freeBusyPeriod(property, strings.TrimSpace(value))
			if !ok {
				continue
			}
			if !periodInTimeRange(start, end, rangeStart, rangeEnd) {
				continue
			}
			intervals = append(intervals, freeBusyInterval{start: start, end: end, fbType: fbType})
		}
	}
	return intervals
}

// mergeFreeBusyPeriods removes values that cannot form an RFC 5545 PERIOD,
// then de-duplicates and coalesces the remaining periods per FBTYPE. The result
// is in the ascending start order RFC 5545 §3.8.2.6 asks it to publish in.
//
// The argument is reordered in place: grouping by type is what lets the single
// pass below coalesce, so the caller passes ownership of the slice.
func mergeFreeBusyPeriods(intervals []freeBusyInterval) []freeBusyInterval {
	valid := intervals[:0]
	for _, interval := range intervals {
		if interval.end.After(interval.start) {
			valid = append(valid, interval)
		}
	}
	intervals = valid
	if len(intervals) < 2 {
		return intervals
	}
	// Only periods of the same FBTYPE may merge, and §7.10 lets two types cover
	// one interval, so the grouping is internal to the merge rather than the
	// order the result is published in.
	slices.SortFunc(intervals, func(a, b freeBusyInterval) int {
		if order := strings.Compare(a.fbType, b.fbType); order != 0 {
			return order
		}
		return compareFreeBusyPlacement(a, b)
	})

	merged := make([]freeBusyInterval, 0, len(intervals))
	for _, interval := range intervals {
		if len(merged) == 0 {
			merged = append(merged, interval)
			continue
		}
		last := &merged[len(merged)-1]
		if last.fbType != interval.fbType || interval.start.After(last.end) {
			merged = append(merged, interval)
			continue
		}
		if interval.end.After(last.end) {
			last.end = interval.end
		}
	}

	slices.SortFunc(merged, func(a, b freeBusyInterval) int {
		if order := compareFreeBusyPlacement(a, b); order != 0 {
			return order
		}
		// Two types covering one interval need a tie-break, or the order two
		// equally-placed periods come out in depends on candidate order.
		return strings.Compare(a.fbType, b.fbType)
	})
	return merged
}

// compareFreeBusyPlacement orders two periods by where they fall, which is the
// start-then-end order RFC 5545 §3.8.2.6 publishes in.
func compareFreeBusyPlacement(a, b freeBusyInterval) int {
	if order := a.start.Compare(b.start); order != 0 {
		return order
	}
	return a.end.Compare(b.end)
}

// freeBusyExtent is where a calendar object starts, how long one occurrence of
// it lasts, and the resolver that placed both -- so the recurrence expansion
// resolves the rest of the set the same way, and the recurring and
// non-recurring paths cannot disagree about the same event.
type freeBusyExtent struct {
	start   time.Time
	length  ical.Duration
	resolve ical.RecurrenceTimeResolver
}

// extent resolves the interval one occurrence of master occupies.
//
// Values resolve through the zone the candidate was parsed with, which RFC 4791
// §7.3 makes the collection's CALDAV:calendar-timezone for this report. A
// floating DTSTART names a wall clock rather than an instant, so reading it as
// UTC publishes a period hours away from the one the client asked about. The
// denormalized store columns are the fallback for a master whose own DTSTART
// does not resolve, which is the only case where they say more than the
// component does.
//
// master is the component freeBusyIntervals expanded the recurrence set from,
// so the extent and the periods derived from it cannot come to describe two
// different components of one resource.
func (c freeBusyCandidate) extent(master *icalNode) (freeBusyExtent, bool) {
	if dtstart, ok := c.matcher.dateValue(master, "DTSTART", noShift); ok {
		length := c.matcher.occurrenceWindow(master, dtstart)
		if length.Sign() == 0 {
			end := withStoredDTEndFallback(c.matcher, master, c.event, dtstart, dtstart.instant)
			length = ical.ExactDuration(end.Sub(dtstart.instant))
		}
		return freeBusyExtent{
			start:   dtstart.instant,
			length:  length,
			resolve: c.matcher,
		}, true
	}
	if c.event.DTStart == nil {
		return freeBusyExtent{}, false
	}
	return freeBusyExtent{
		start:   *c.event.DTStart,
		length:  ical.ExactDuration(freeBusyColumnLength(c.event, *c.event.DTStart)),
		resolve: c.matcher,
	}, true
}

// recurrenceMasterEvent returns the VEVENT defining the recurrence set: the
// first carrying no RECURRENCE-ID. A resource containing only overridden
// instances has no master.
func recurrenceMasterEvent(root *icalNode) *icalNode {
	if root == nil {
		return nil
	}
	for _, child := range root.children {
		if child.name == "VEVENT" && child.count("RECURRENCE-ID") == 0 {
			return child
		}
	}
	return nil
}

// withStoredDTEndFallback is end, as the caller already placed it with
// eventOccurrenceEnd or occurrenceWindow, except when node carries a DTEND
// that does not read and no usable DURATION, and dtstart is a DATE-TIME
// rather than a DATE: both readers then place end at dtstart itself, RFC 5545
// §3.6.1's rule for an event that states no end at all, but a DTEND present
// and unreadable is not that absence. The length the event's stored dtstart
// and dtend columns keep for such a row -- what ical.StoredEventEnd and the
// v1.2.0 repair carry forward from a 1.1.x release's own reading of it --
// answers instead, so the row's busy time is not lost to a column read as
// empty only because this reader is stricter than the one that stored it.
//
// The columns describe the one component the store derives them from, the
// primary VEVENT (primaryEventNode), so only that node takes their length;
// any other component of the resource, an override with its own unreadable
// DTEND among them, is left at the end its own octets place. The length is
// placed from dtstart, the instant this reader resolves for the node, which
// differs from the column's for a floating start, read in the collection's
// zone here and as UTC wall time there.
func withStoredDTEndFallback(matcher calendarTimeRangeMatcher, node *icalNode, event store.Event, dtstart icalTimeValue, end time.Time) time.Time {
	if dtstart.isDate || !end.Equal(dtstart.instant) || node.count("DTEND") == 0 {
		return end
	}
	if event.DTStart == nil || event.DTEnd == nil || node != primaryEventNode(matcher.root) {
		return end
	}
	if _, ok := matcher.dateValue(node, "DTEND", noShift); ok {
		return end
	}
	if _, ok := componentDuration(node, "DURATION"); ok {
		return end
	}
	if length := event.DTEnd.Sub(*event.DTStart); length > 0 {
		return dtstart.instant.Add(length)
	}
	return end
}

// primaryEventNode is the VEVENT the store derives an object's denormalized
// columns from, chosen as primaryEventMetadata and ical.PrimaryVEventComponent
// choose it: the first carrying no RECURRENCE-ID, else the first.
func primaryEventNode(root *icalNode) *icalNode {
	if master := recurrenceMasterEvent(root); master != nil {
		return master
	}
	if root == nil {
		return nil
	}
	for _, child := range root.children {
		if child.name == "VEVENT" { // every VEVENT carries RECURRENCE-ID here
			return child
		}
	}
	return nil
}

// freeBusyColumnLength reads the length off the denormalized columns, for an
// event whose own octets bound nothing. RFC 5545 §3.6.1 ends an event carrying
// a DATE-TIME DTSTART and no DTEND at that same instant, so nothing left to read
// means zero rather than a guessed length.
func freeBusyColumnLength(event store.Event, start time.Time) time.Duration {
	if event.DTEnd != nil {
		if length := event.DTEnd.Sub(start); length > 0 {
			return length
		}
	}
	if event.AllDay {
		return 24 * time.Hour
	}
	return 0
}
