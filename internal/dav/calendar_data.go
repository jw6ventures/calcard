package dav

import (
	"errors"
	"fmt"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
)

// supportedCalendarDataRequest reports whether a CALDAV:calendar-data in a
// calendaring REPORT names a media type the server can return. RFC 4791 §7.8
// and §7.9 make an unsupported content-type or version a
// CALDAV:supported-calendar-data failure, and §9.6 defaults both attributes to
// the single pair CALDAV:supported-calendar-data advertises. Distinct from the
// §5.3.2.1 precondition of the same name, which governs stored data.
func supportedCalendarDataRequest(calData *calendarDataEl) bool {
	if calData == nil {
		return true
	}
	if calData.ContentType != nil && !strings.EqualFold(*calData.ContentType, "text/calendar") {
		return false
	}
	if calData.Version == nil {
		return true
	}
	for _, supported := range calendarDataVersions {
		if *calData.Version == supported {
			return true
		}
	}
	return false
}

// calendarDataProjection is what a REPORT response needs to render
// CALDAV:calendar-data: the §9.6 selection, and the zone RFC 4791 §7.3 makes
// its recurrence arithmetic resolve floating values against. PROPFIND has
// neither and passes the zero value, which projects nothing.
type calendarDataProjection struct {
	selection *calendarDataEl
	zone      floatingZone
	// index is the selection resolved by name. One report applies one selection
	// to every resource it matches, so building it per resource would multiply
	// the request body against the collection.
	index *calendarCompIndex
	// pool, when set, is the request-wide budget the projection's reparse of
	// each resource draws on besides its own per-evaluation cap.
	pool *ical.RequestWork
	// maxOctets, when positive, bounds the projected data of one resource: a
	// projection whose output would pass it stops there with
	// errCalendarDataTooLarge instead of being built whole. A REPORT sets it
	// to what its multistatus byte budget has left, which a resource past it
	// cannot fit anyway.
	maxOctets int
}

// newCalendarDataProjection resolves the §9.6 selection by name once, for the
// whole report.
func newCalendarDataProjection(selection *calendarDataEl, zone floatingZone) calendarDataProjection {
	projection := calendarDataProjection{selection: selection, zone: zone}
	if selection != nil && selection.Comp != nil {
		projection.index = newCalendarCompIndex(calendarDataRootSelection(selection.Comp))
	}
	return projection
}

// withPool returns the projection sharing every other field, with pool as the
// request-wide budget its reparse of each resource draws on.
func (p calendarDataProjection) withPool(pool *ical.RequestWork) calendarDataProjection {
	p.pool = pool
	return p
}

// withZone returns the projection sharing every other field, with zone as the
// RFC 4791 §7.3 zone its recurrence arithmetic resolves floating values in.
func (p calendarDataProjection) withZone(zone floatingZone) calendarDataProjection {
	p.zone = zone
	return p
}

// withOutputLimit returns the projection sharing every other field, with the
// output of one resource bounded by maxOctets (calendarDataProjection.maxOctets).
func (p calendarDataProjection) withOutputLimit(maxOctets int) calendarDataProjection {
	p.maxOctets = maxOctets
	return p
}

// requested reports whether the response carries CALDAV:calendar-data at all,
// which is a different question from whether the selection narrows it.
func (p calendarDataProjection) requested() bool {
	return p.selection != nil
}

func reportCalendarData(report *reportRequest) *calendarDataEl {
	if report.Prop != nil && report.Prop.CalendarData != nil {
		return report.Prop.CalendarData
	}
	if report.CalendarData != nil {
		return report.CalendarData
	}
	return nil
}

// filterICalendarData applies the RFC 4791 §9.6 selection to one stored
// calendar object resource.
//
// A selection that narrows nothing returns the stored octets untouched: §9.6
// returns the resource in its entirety when the request names no CALDAV:comp,
// and a report that only names CALDAV:calendar-data owes the client exactly
// what was PUT. The object is read as parseStoredICalendarObject reads it, the
// same reading calendar-query matched it by, and one holding no VCALENDAR is
// likewise returned as it stands, since a projection cannot be derived from a
// tree that was never built.
//
// A recurrence transform the request's work cannot afford is an error rather
// than a projection read through zones the work could not follow: the resource
// is answered with a 500 of its own inside the multistatus.
func filterICalendarData(raw string, projection calendarDataProjection) (string, error) {
	selection := projection.selection
	if selection == nil || selection.empty() {
		return raw, nil
	}
	transforms := selection.Expand != nil || selection.LimitRecurrenceSet != nil
	if transforms && projection.pool.Exhausted() {
		return "", errRecurrenceWorkSpent
	}
	root, err := parseStoredICalendarObject(raw)
	if err != nil {
		return raw, nil
	}
	index := projection.index
	if index == nil && selection.Comp != nil {
		// A projection built without newCalendarDataProjection still projects
		// correctly, at the per-resource cost the index exists to avoid.
		index = newCalendarCompIndex(calendarDataRootSelection(selection.Comp))
	}
	projected, err := projectCalendarData(root, raw, selection, index, projection.zone, projection.pool, projection.maxOctets)
	if err != nil {
		return "", err
	}
	if transforms && projection.pool.Exhausted() {
		return "", errRecurrenceWorkSpent
	}
	data := writeICalendarObject(projected)
	if projection.maxOctets > 0 && len(data) > projection.maxOctets {
		return "", errCalendarDataTooLarge
	}
	return data, nil
}

// errRecurrenceWorkSpent is why a resource's recurrence transform was refused:
// the request's recurrence and observance work ran out.
var errRecurrenceWorkSpent = errors.New("the request's recurrence work is spent")

// errCalendarDataTooLarge is why a projection stopped before its output was
// built whole: it passed the projection's maxOctets. It is a
// errMultistatusTooLarge, which is what the answer carrying it would meet.
var errCalendarDataTooLarge = fmt.Errorf("projected calendar data passes the remaining multistatus budget: %w", errMultistatusTooLarge)

// projectCalendarData applies the recurrence transform, then the free-busy
// trim, then the component and property selection. That is not the order the
// §9.6 content model lists the elements in: the first two rewrite the
// recurrence set and the third decides what of it is returned, so selection has
// to run last or it would judge components the transforms have not produced yet.
//
// Every transform reads dates through one matcher, built over the resource as
// it was stored. A transform hands the next one the tree it produced, which is
// not the document any more -- expansion removes the VTIMEZONE a later value
// may still name -- so the zone lookups have to keep answering from the parse.
func projectCalendarData(root *icalNode, raw string, selection *calendarDataEl, index *calendarCompIndex, zone floatingZone, pool *ical.RequestWork, maxOctets int) (*icalNode, error) {
	m := newCalendarTimeRangeMatcher(raw, root, zone).withPool(pool)
	source := root
	var compSelection *calendarCompIndex
	if selection.Comp != nil {
		compSelection = index
	}
	switch {
	case selection.Expand != nil:
		source = expandCalendarData(m, source, *selection.Expand, maxOctets, compSelection)
	case selection.LimitRecurrenceSet != nil:
		source = limitCalendarRecurrenceSet(m, source, *selection.LimitRecurrenceSet)
	}
	if selection.LimitFreeBusySet != nil {
		source = limitCalendarFreeBusySet(m, source, *selection.LimitFreeBusySet)
	}
	if *m.expansionError != nil {
		return nil, *m.expansionError
	}
	if selection.Comp == nil {
		return source, nil
	}
	// §9.6.5 requires an expanded instance to carry the RECURRENCE-ID naming it,
	// unconditionally. §9.6's permission to return data that is invalid per its
	// media type covers properties the *media type* requires and the request did
	// not select, which is a different set: the identifier only exists because
	// the server expanded, so a client cannot be said to have declined it.
	var mandatory icalNameSet
	if selection.Expand != nil {
		mandatory = recurrenceIDName
	}
	projected := selectComponent(source, index, mandatory)
	if projected == nil {
		return nil, nil
	}
	return projected, nil
}

// calendarDataRootSelection scopes the request's CALDAV:comp to the VCALENDAR
// root. §9.6.1 nests the selection under a comp naming VCALENDAR, but a client
// naming an inner component alone is asking for that component out of a
// resource that is still one iCalendar object, so the selection is read as
// nested under an implicit VCALENDAR rather than as a root that matches nothing.
func calendarDataRootSelection(comp *calendarComp) *calendarComp {
	if strings.EqualFold(comp.Name, "VCALENDAR") {
		return comp
	}
	return &calendarComp{Name: "VCALENDAR", Comp: []calendarComp{*comp}}
}

// calendarCompIndex is one CALDAV:comp of the §9.6.1 selection with its
// children resolved by name. The selection is matched against every property of
// every component of every resource a report returns, so scanning it costs the
// request body multiplied by the collection -- the CPU exhaustion RFC 4791 §11
// asks a server to guard against. iCalendar names are case-insensitive, so the
// keys are upper-cased.
type calendarCompIndex struct {
	name    string
	allProp bool
	allComp bool
	// props and comps are nil under allProp and allComp respectively, where the
	// selection names no child to resolve.
	props map[string]calendarProp
	comps map[string]*calendarCompIndex
}

// newCalendarCompIndex resolves sel and everything below it. A name repeated
// among siblings keeps its first occurrence, which is the element a scan in
// document order would have stopped at.
func newCalendarCompIndex(sel *calendarComp) *calendarCompIndex {
	index := &calendarCompIndex{
		name:    sel.Name,
		allProp: sel.AllProp,
		allComp: sel.AllComp,
	}
	if !sel.AllProp && len(sel.Prop) > 0 {
		index.props = make(map[string]calendarProp, len(sel.Prop))
		for _, prop := range sel.Prop {
			key := strings.ToUpper(prop.Name)
			if _, seen := index.props[key]; !seen {
				index.props[key] = prop
			}
		}
	}
	if !sel.AllComp && len(sel.Comp) > 0 {
		index.comps = make(map[string]*calendarCompIndex, len(sel.Comp))
		for i := range sel.Comp {
			key := strings.ToUpper(sel.Comp[i].Name)
			if _, seen := index.comps[key]; !seen {
				index.comps[key] = newCalendarCompIndex(&sel.Comp[i])
			}
		}
	}
	return index
}

// selectComponent returns the copy of node that sel admits: the properties
// under (allprop | prop*) and the sub-components under (allcomp | comp*), per
// RFC 4791 §9.6.1. A bare CALDAV:comp names neither, and matching zero of each
// is what its content model says, so it returns the component alone. Properties
// named in mandatory survive whatever the selection said. nil means sel names
// no component matching node.
func selectComponent(node *icalNode, sel *calendarCompIndex, mandatory icalNameSet) *icalNode {
	if !strings.EqualFold(sel.name, node.name) {
		return nil
	}
	projected := &icalNode{name: node.name}
	if sel.allProp {
		projected.properties = append(projected.properties, node.properties...)
	} else {
		for _, property := range node.properties {
			if mandatory.contains(property.name) {
				projected.properties = append(projected.properties, property)
				continue
			}
			if selected, ok := selectProperty(property, sel.props); ok {
				projected.properties = append(projected.properties, selected)
			}
		}
	}
	if sel.allComp {
		projected.children = append(projected.children, node.children...)
		return projected
	}
	for _, child := range node.children {
		selectedChild, ok := sel.comps[strings.ToUpper(child.name)]
		if !ok {
			continue
		}
		if projectedChild := selectComponent(child, selectedChild, mandatory); projectedChild != nil {
			projected.children = append(projected.children, projectedChild)
		}
	}
	return projected
}

// selectProperty matches one content line against the CALDAV:prop selection,
// keeping every occurrence of a named property rather than the first: two
// ATTENDEEs are two content lines and §9.6.4 names neither of them individually.
func selectProperty(property icalProperty, selected map[string]calendarProp) (icalProperty, bool) {
	want, ok := selected[strings.ToUpper(property.name)]
	if !ok {
		return icalProperty{}, false
	}
	if want.NoValue {
		property.value = ""
	}
	return property, true
}
