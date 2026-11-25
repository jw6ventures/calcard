package dav

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// calendarReportResponses runs one REPORT against a calendar collection.
// targetResource is the resource name when the Request-URI is a calendar object
// resource rather than the collection, which RFC 4791 §7 supports for
// calendar-query and calendar-multiget; it is empty for a collection target.
func (h *DavServer) calendarReportResponses(ctx context.Context, user *store.User, cal *store.CalendarAccess, principalHref, responsePath, targetResource string, report reportRequest, request *http.Request) (reportAnswer, error) {
	// RFC 4791 §7: a report whose Request-URI names a calendar object resource
	// runs against that resource, so a URI naming none has nothing to report on.
	// That is a request-level 404, not a 207 saying the resource matched nothing.
	if targetResource != "" {
		event, err := h.store.Events.GetByResourceName(ctx, cal.ID, targetResource)
		if err != nil {
			return reportAnswer{}, fmt.Errorf("failed to fetch event: %w", err)
		}
		if event == nil {
			return reportAnswer{}, store.ErrNotFound
		}
	}
	// The §7.3 zone every floating value in this report resolves against, the
	// filter's and the projection's alike -- carried on the projection so the
	// two cannot be given different readings of the same request. Only
	// calendar-query carries a CALDAV:timezone of its own; the other reports
	// fall back to the collection property, as §7.3 orders.
	pool := davRequestStateFromContext(ctx).requestWork(ctx, reportWorkBudget)
	projection := newCalendarDataProjection(reportCalendarData(report), reportFloatingZone(report.Timezone, cal.Timezone)).withPool(pool)
	req := calendarReportRequest{
		user:           user,
		cal:            cal,
		principalHref:  principalHref,
		collectionPath: responsePath,
		targetResource: targetResource,
		targetHref:     reportTargetHref(request, targetResource),
		projection:     projection,
		selector:       report.selector,
		request:        request,
	}
	switch report.XMLName.Local {
	case "calendar-multiget":
		res, err := h.calendarMultiGet(ctx, req, report.Hrefs)
		return reportAnswer{responses: res}, err
	case "calendar-query":
		res, err := h.calendarQuery(ctx, req, report.Filter)
		return reportAnswer{responses: res}, err
	case "sync-collection":
		return h.calendarSyncCollection(ctx, req, report)
	default:
		// RFC 3253 §3.6: unknown report types must be refused, not answered
		// with a full dump of the collection.
		return reportAnswer{}, errUnsupportedReport
	}
}

// calendarReportRequest is what every calendar REPORT entry point needs to know
// about one request: who is asking, the collection it runs against, where the
// responses it builds are rooted, and how a matching resource is projected and
// selected from. It is built once per report so a value every entry point needs
// -- such as the §7.3 zone on the projection -- arrives through one field.
type calendarReportRequest struct {
	user *store.User
	cal  *store.CalendarAccess
	// principalHref names the owner sync-collection reports on the collection.
	principalHref string
	// collectionPath roots every response href. It names the collection even
	// when the Request-URI is one of its object resources.
	collectionPath string
	// targetResource is the resource name when the Request-URI names a calendar
	// object resource rather than the collection, which RFC 4791 §7 allows for
	// calendar-query and calendar-multiget. It is empty for a collection target.
	targetResource string
	// targetHref is the href the Request-URI names targetResource by, which a
	// report run against that resource answers under. It is empty for a
	// collection target.
	targetHref string
	projection calendarDataProjection
	selector   propertySelector
	// request is the HTTP request the report arrived on, which multiget needs to
	// resolve a DAV:href naming an absolute URI against.
	request *http.Request
}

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
		if pool.Exhausted() {
			// The request's recurrence work is spent, so no further walk or
			// zone listing can be afforded. The resource is kept unevaluated,
			// as one whose expansion ran out of work is, which costs a client
			// a fetch where leaving it out would cost the client the resource.
			filtered = append(filtered, event)
			continue
		}
		matched, err := matchEventFilter(event, filter, zone, pool)
		if err != nil {
			return nil, err
		}
		// A verdict reached while the work ran out is not one: the zones it
		// was read through could not be followed.
		if matched || pool.Exhausted() {
			filtered = append(filtered, event)
		}
	}
	return filtered, nil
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
	if filter.TimeRange != nil {
		start, end, ok := calendarTimeRangeBounds(filter.TimeRange)
		if !ok {
			return false
		}
		if !matcher.componentSetInTimeRange(node, parent, start, end) {
			return false
		}
	}
	for i := range filter.PropFilter {
		if !matchesPropFilter(matcher, parent, node, &filter.PropFilter[i]) {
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
			return unescapeCalendarText(property.value)
		}
		return property.value
	}
	if calendarTextProperties.contains(property.name) {
		return unescapeCalendarText(property.value)
	}
	if _, standard := knownICalendarProperties[property.name]; !standard {
		return unescapeCalendarText(property.value)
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

// calendarQueryVEventTimeRange picks the time-range a calendar-query may narrow
// its database read with: the one spelled directly on the VEVENT comp-filter,
// since the store derives its dtstart/dtend metadata from VEVENT rows alone.
//
// A range nested deeper is not usable. It bounds the sub-component it is scoped
// to -- a VALARM whose TRIGGER fires days from the event it belongs to, say --
// and narrowing on the enclosing VEVENT's own columns would drop a resource that
// RFC 4791 §9.9 matches. Absent a range on the VEVENT itself the report reads
// the collection unnarrowed and the in-memory pass decides.
func calendarQueryVEventTimeRange(filter *calFilter) *timeRange {
	if filter == nil || !strings.EqualFold(filter.CompFilter.Name, "VCALENDAR") {
		return nil
	}
	for i := range filter.CompFilter.CompFilter {
		child := &filter.CompFilter.CompFilter[i]
		if strings.EqualFold(child.Name, "VEVENT") {
			return child.TimeRange
		}
	}
	return nil
}

// eventFilterFromCalFilter derives the SQL pushdown for a calendar-query
// time-range. It returns ok=false when there is no usable (valid) time-range, so
// the caller falls back to an unfiltered fetch. Only the time-range is pushed;
// prop-filter/text-match semantics are left to the in-memory pass. The result is
// a superset -- the store's recurrence_until bound keeps potentially-recurring
// rows, and applyCalendarFilter still runs to produce the exact set.
func eventFilterFromCalFilter(filter *calFilter) (store.EventFilter, bool) {
	return eventFilterFromTimeRange(calendarQueryVEventTimeRange(filter))
}

// maxStoredInstantSkew bounds how far the instant the RFC 4791 §9.9 test judges
// can sit from the denormalized dtstart/dtend the narrowing predicates read.
//
// A column is written through ical.ObjectTimes, which reads a TZID as the
// §9.9 evaluator does, but reads a floating value, and a TZID neither the
// resource nor the host defines, as UTC where the evaluator reads them in the
// §7.3 zone. Columns a 1.1.x release stored may instead hold a reading of
// every TZID against the host's zone database, with one the host does not
// know read as UTC, where the evaluator reads the VTIMEZONE the resource
// ships; no pass re-reads such columns, so they stay until the object is
// written again. A shipped observance offset reaches
// ±23:59:59 and a host zone reaches ±16:00 once the pre-1900 local-mean-time
// entries CALDAV:min-date-time admits are in play, so 48 hours covers every
// pairing of the two.
const maxStoredInstantSkew = 48 * time.Hour

// eventFilterFromTimeRange turns a request time-range into the narrowing the
// database read applies. The rows it keeps are a superset; the exact RFC 4791
// §9.9 test runs in memory afterwards.
//
// Both bounds carry maxStoredInstantSkew. Narrowing to the range as spelled
// drops rows whose column and resolved instant disagree, and no later pass can
// recover a row the query did not return.
func eventFilterFromTimeRange(tr *timeRange) (store.EventFilter, bool) {
	if tr == nil {
		return store.EventFilter{}, false
	}
	start, end, ok := calendarTimeRangeBounds(tr)
	if !ok {
		return store.EventFilter{}, false
	}
	ef := store.EventFilter{}
	if strings.TrimSpace(tr.Start) != "" {
		s := start.Add(-maxStoredInstantSkew)
		ef.Start = &s
	}
	if strings.TrimSpace(tr.End) != "" {
		e := end.Add(maxStoredInstantSkew)
		ef.End = &e
	}
	if ef.Start == nil && ef.End == nil {
		return store.EventFilter{}, false
	}
	return ef, true
}

// listBoundedCalendarEvents reads a calendar in keyset pages rather than whole,
// so a collection larger than the report will examine costs one page instead of
// its full size in memory.
func (h *DavServer) listBoundedCalendarEvents(ctx context.Context, calendarID int64, filter store.EventFilter) ([]store.Event, error) {
	return collectBoundedPages(ctx, h.reportCandidateRowLimit(),
		func(ctx context.Context, afterID int64) ([]store.Event, error) {
			return h.store.Events.ListForCalendarPageAfter(ctx, calendarID, afterID, multistatusPageSize, filter)
		}, eventID)
}

func (h *DavServer) calendarQuery(ctx context.Context, req calendarReportRequest, filter *calFilter) ([]response, error) {
	if req.targetResource != "" {
		return h.calendarObjectQuery(ctx, req, filter)
	}
	databaseFilter, _ := eventFilterFromCalFilter(filter)
	buildLimit := h.multistatusBuildLimit()
	rowLimit := h.reportCandidateRowLimit()
	// Only the first maxReportResponses matches can reach the answer -- one
	// more refuses the report -- so only they are charged to the byte budget as
	// they are built: a query whose matches carry more calendar data than the
	// multistatus ceiling stops with the encoder's 507 before it reads, filters
	// or projects the rest. The one-past-the-limit look-ahead is never sent and
	// costs nothing.
	certain := h.maxReportResponses()
	dataSent := calendarDataSent(req.selector, req.projection)
	budget := h.newMultistatusByteBudget()
	baseHref := strings.TrimSuffix(req.collectionPath, "/") + "/"
	// The build limit is a ceiling, not a size: an operator may set the response
	// limit to unlimited, and a collection is read one page at a time whatever
	// the limit says. Preallocating a page keeps the growth cheap without
	// letting a configured value decide an allocation.
	responses := make([]response, 0, min(buildLimit, multistatusPageSize))
	afterID := int64(0)
	scanned := 0
	for len(responses) < buildLimit {
		events, err := h.store.Events.ListForCalendarPageAfter(ctx, req.cal.ID, afterID, multistatusPageSize, databaseFilter)
		if err != nil {
			return nil, fmt.Errorf("failed to list events: %w", err)
		}
		if len(events) == 0 {
			break
		}
		scanned += len(events)
		if scanned > rowLimit {
			return nil, errNumberOfMatchesExceeded
		}

		matching := events
		if filter != nil {
			matching, err = applyCalendarFilter(ctx, matching, filter, req.projection.zone, req.projection.pool)
			if err != nil {
				return nil, err
			}
		}
		matching, err = h.filterReadableCalendarEvents(ctx, req.user, req.cal, matching)
		if err != nil {
			return nil, err
		}
		// An expanded or limited recurrence set can take milliseconds per
		// resource, so the request is checked before each one for the reason
		// applyCalendarFilter does.
		for _, event := range matching {
			if len(responses) >= buildLimit {
				break
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			resp := rawCalendarResourceReportResponse(calendarObjectHref(baseHref, eventResourceName(event)), event, req.projection)
			if len(responses) < certain {
				if err := budget.spendCalendar(resp, dataSent); err != nil {
					return nil, err
				}
			}
			responses = append(responses, resp)
		}
		lastID := events[len(events)-1].ID
		if lastID <= afterID || len(events) < multistatusPageSize {
			break
		}
		afterID = lastID
	}
	// The build runs one response past the limit precisely so the overflow is a
	// fact rather than an inference: a set that stopped exactly at the limit is
	// a complete answer, and one response more is not.
	if len(responses) > h.maxReportResponses() {
		return nil, errNumberOfMatchesExceeded
	}

	return h.finishCalendarReportResponses(ctx, req.user, responses, req.selector, req.projection.requested())
}

func (h *DavServer) calendarMultiGet(ctx context.Context, req calendarReportRequest, hrefs []string) ([]response, error) {
	// RFC 4791 §9.10 requires at least one DAV:href, so the grammar pass has
	// already refused a body carrying none: there is no hrefless multiget to
	// answer with a dump of the collection.

	// §7.9 owes one DAV:response per href, so an href list past what the server
	// will answer is refused rather than trimmed: a trimmed list would present
	// the leading hrefs as the whole answer.
	if len(hrefs) > h.multigetHrefLimit() {
		return nil, errTooManyHrefs
	}
	// Apple clients multiget hundreds of hrefs after a sync, so each href is
	// resolved once and the events and their ACL entries are read in batches,
	// one of each per page of hrefs, instead of one event query plus one full
	// privilege evaluation per href.
	resolved := make([]resolvedObjectHref, len(hrefs))
	inScope := make([]bool, len(hrefs))
	for i, href := range hrefs {
		target, ok := h.resolveCalendarHrefForRequest(href, req.request)
		resolved[i] = target
		if !ok {
			continue
		}
		names, err := h.calendarSegmentNames(ctx, req.user, target.Segment, req.cal.ID)
		if err != nil {
			return nil, err
		}
		if !names {
			continue
		}
		name, err := h.resolveMemberName(ctx, davPathCalendar, req.cal.ID, target.MemberSegment)
		if err != nil {
			return nil, err
		}
		target.ResourceName = name
		resolved[i] = target
		inScope[i] = multigetHrefInScope(req.targetResource, name)
	}
	answer := func(i int, eventsByName map[string]*store.Event, decider *batchedObjectACLDecider) response {
		// RFC 4791 §7.9: every requested href needs a DAV:response, so an
		// unresolvable or out-of-scope one reports 404 under the best href the
		// request gives us instead of being dropped.
		if !inScope[i] {
			return response{Href: multiGetFallbackHref(hrefs[i], resolved[i].Path, req.collectionPath), Status: httpStatusNotFound}
		}
		// RFC 4791 §7.9: each response names its resource by the href the
		// client sent, so the client can match it to its request.
		responseHref := resolved[i].Path
		uid := resolved[i].ResourceName
		ev := eventsByName[uid]
		if ev == nil {
			return response{Href: responseHref, Status: httpStatusNotFound}
		}
		allowed, denied := calendarPrivilegeDecisionWithDecider(req.cal, uid, "read", decider)
		if !allowed && !denied {
			allowed = req.cal.EffectivePrivileges().Allows("read")
		}
		if !allowed {
			return response{Href: responseHref, Status: httpStatusNotFound}
		}
		return rawCalendarResourceReportResponse(responseHref, *ev, req.projection)
	}
	// Every response is charged to the byte budget as it is built, so a
	// multiget naming thousands of large events stops with the encoder's 507
	// once what it has built passes the multistatus ceiling, before it reads
	// or projects the pages that follow. A multiget whose hrefs all fail to
	// resolve still owes the client a response per href, so only the
	// repository reads are skipped for a page naming nothing in scope.
	dataSent := calendarDataSent(req.selector, req.projection)
	budget := h.newMultistatusByteBudget()
	responses := make([]response, 0, len(hrefs))
	for start := 0; start < len(hrefs); start += multistatusPageSize {
		end := min(start+multistatusPageSize, len(hrefs))
		uids := make([]string, 0, end-start)
		seen := make(map[string]struct{}, end-start)
		for i := start; i < end; i++ {
			if !inScope[i] {
				continue
			}
			if _, duplicate := seen[resolved[i].ResourceName]; duplicate {
				continue
			}
			seen[resolved[i].ResourceName] = struct{}{}
			uids = append(uids, resolved[i].ResourceName)
		}
		var events []store.Event
		var prefetchedACLEntries map[string][]store.ACLEntry
		if len(uids) > 0 {
			var err error
			events, err = h.store.Events.ListByResourceNames(ctx, req.cal.ID, uids)
			if err != nil {
				return nil, fmt.Errorf("failed to fetch events: %w", err)
			}
			prefetchedACLEntries, err = h.prefetchCalendarACLEntries(ctx, req.user, req.cal.ID, events)
			if err != nil {
				return nil, err
			}
		}
		eventsByName := make(map[string]*store.Event, len(events))
		for i := range events {
			eventsByName[eventResourceName(events[i])] = &events[i]
		}
		decider := newBatchedObjectACLDecider(req.user, req.cal.UserID, calendarCollectionResourcePath(req.cal.ID), prefetchedACLEntries)
		for i := start; i < end; i++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			resp := answer(i, eventsByName, decider)
			if err := budget.spendCalendar(resp, dataSent); err != nil {
				return nil, err
			}
			responses = append(responses, resp)
		}
	}
	return h.finishCalendarReportResponses(ctx, req.user, responses, req.selector, req.projection.requested())
}

// eventsWithResourceName narrows a generated event set to the one resource an
// object-resource Request-URI names.
func eventsWithResourceName(events []store.Event, resourceName string) []store.Event {
	for i := range events {
		if eventResourceName(events[i]) == resourceName {
			return []store.Event{events[i]}
		}
	}
	return nil
}

// multigetHrefInScope reports whether a resolved multiget href names the
// resource the Request-URI names. RFC 4791 §7.9 scopes a multiget run against a
// calendar object resource to that resource, so an href naming a sibling is out
// of scope; a collection target (empty targetResource) admits every member.
func multigetHrefInScope(targetResource, uid string) bool {
	return targetResource == "" || targetResource == uid
}

// calendarObjectQuery answers a calendar-query whose Request-URI is a single
// calendar object resource (RFC 4791 §7). The filter still decides whether the
// resource is reported, so a non-matching resource yields an empty multistatus.
func (h *DavServer) calendarObjectQuery(ctx context.Context, req calendarReportRequest, filter *calFilter) ([]response, error) {
	event, err := h.store.Events.GetByResourceName(ctx, req.cal.ID, req.targetResource)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch event: %w", err)
	}
	var matching []store.Event
	if event != nil {
		matching = []store.Event{*event}
		if filter != nil {
			matching, err = applyCalendarFilter(ctx, matching, filter, req.projection.zone, req.projection.pool)
			if err != nil {
				return nil, err
			}
		}
		matching, err = h.filterReadableCalendarEvents(ctx, req.user, req.cal, matching)
		if err != nil {
			return nil, err
		}
	}
	responses := make([]response, 0, len(matching))
	for _, event := range matching {
		responses = append(responses, rawCalendarResourceReportResponse(req.targetHref, event, req.projection))
	}
	return h.finishCalendarReportResponses(ctx, req.user, responses, req.selector, req.projection.requested())
}

// reportTargetHref is the href a report whose Request-URI names the object
// resource targetResource answers it under: the Request-URI itself.
func reportTargetHref(request *http.Request, targetResource string) string {
	if targetResource == "" || request == nil || request.URL == nil {
		return ""
	}
	return requestObjectHref(request.Context(), request.URL.Path)
}

// calendarSegmentNames reports whether a collection segment of an href names
// calendar calendarID, as the same segment in a Request-URI would. A segment
// naming no calendar, or more than one, names none of them, which a multiget
// answers as that member's 404; a lookup that failed is returned as the error
// it is, so the report fails rather than reporting the member missing.
func (h *DavServer) calendarSegmentNames(ctx context.Context, user *store.User, segment string, calendarID int64) (bool, error) {
	id, ok, err := h.resolveCalendarID(ctx, user, segment)
	if err != nil {
		if collectionSegmentUnresolved(err) {
			return false, nil
		}
		return false, err
	}
	return ok && id == calendarID, nil
}

// calendarDataSent reports whether the resource responses a calendar REPORT
// builds still carry their CALDAV:calendar-data once
// finishCalendarReportResponses has filtered them. Only a DAV:prop selection
// keeps it, and only when the request names calendar-data: DAV:allprop and
// DAV:propname strip it, and a report selecting no properties drops every
// propstat.
func calendarDataSent(selector propertySelector, projection calendarDataProjection) bool {
	if selector.AllProp || selector.PropName || selector.Prop == nil {
		return false
	}
	return selector.Prop.CalendarData != nil || projection.requested()
}

func (h *DavServer) calendarSyncCollection(ctx context.Context, req calendarReportRequest, report reportRequest) (reportAnswer, error) {
	position, err := parseStoredSyncPosition(report.SyncToken, "cal", req.cal.ID)
	if err != nil {
		return reportAnswer{}, err
	}
	if position.fresh {
		position.anchor = req.cal.UpdatedAt
	}
	if !h.syncTokenAnswerable(position.anchor, req.cal.UpdatedAt) {
		return reportAnswer{}, errInvalidSyncToken
	}
	limit, err := h.syncPageLimit(report.SyncLimit)
	if err != nil {
		return reportAnswer{}, err
	}
	answer, err := h.fitSyncPage(limit, func(limit int) ([]response, string, error) {
		return h.calendarSyncPage(ctx, req, report, position, limit)
	})
	if err != nil {
		return reportAnswer{}, err
	}
	if !h.syncTokenAnswerable(position.anchor, req.cal.UpdatedAt) {
		return reportAnswer{}, errInvalidSyncToken
	}
	return answer, nil
}

// calendarSyncPage reports up to limit changes of the calendar's change stream
// after position. A page that leaves changes unreported is truncated under RFC
// 6578 §3.6, with a token resuming after its last change; one that reaches the
// end of the stream carries the collection's own token.
func (h *DavServer) calendarSyncPage(ctx context.Context, req calendarReportRequest, report reportRequest, position syncPosition, limit int) ([]response, string, error) {
	page, err := h.store.Events.ListChangesAfter(ctx, req.cal.ID, position.after, !position.fresh, limit)
	if err != nil {
		return nil, "", fmt.Errorf("failed to list changes: %w", err)
	}
	readable, err := h.filterReadableCalendarEvents(ctx, req.user, req.cal, page.Members)
	if err != nil {
		return nil, "", err
	}

	collectionHref := strings.TrimSuffix(req.collectionPath, "/") + "/"
	syncToken, _ := h.calendarSyncTokenValue(req.cal)
	responses := make([]response, 0, len(page.Members)+len(page.Removals)+1)
	if !page.More {
		responses = append(responses, calendarCollectionResponseWithPrivileges(collectionHref, req.cal.Name, req.cal.Calendar, req.principalHref, syncToken, strconv.FormatInt(req.cal.CTag, 10), req.cal.EffectivePrivileges()))
	}
	// The page is read whole, but its events are projected and kept only while
	// what they carry fits the multistatus ceiling, as addressBookSyncPage keeps
	// its cards: a page whose built responses already pass it cannot be
	// encoded whatever follows, so fitSyncPage reads a smaller one, scaled by
	// the leading responses that fitted, and the rest of this page is never
	// projected.
	selector := propertySelector{Prop: report.Prop}
	dataSent := calendarDataSent(selector, req.projection)
	budget := h.newMultistatusByteBudget()
	for _, event := range readable {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		resp := rawCalendarResourceReportResponse(calendarObjectHref(collectionHref, eventResourceName(event)), event, req.projection)
		responses = append(responses, resp)
		if budget.spendCalendar(resp, dataSent) != nil {
			break
		}
	}

	// A member the requester can no longer read is reported removed, so a
	// client that holds it drops it. A first page reports no removals: the
	// client holds nothing yet.
	removed := make(map[string]struct{}, len(page.Removals))
	report404 := func(name string) {
		href := calendarObjectHref(collectionHref, name)
		if _, ok := removed[href]; ok {
			return
		}
		removed[href] = struct{}{}
		responses = append(responses, deletedResponse(href))
	}
	if !position.fresh && len(readable) != len(page.Members) {
		visible := make(map[int64]struct{}, len(readable))
		for _, event := range readable {
			visible[event.ID] = struct{}{}
		}
		for _, event := range page.Members {
			if _, ok := visible[event.ID]; !ok {
				report404(eventResourceName(event))
			}
		}
	}
	for _, tombstone := range page.Removals {
		report404(deletedResourceName(tombstone))
	}

	responses, err = h.finishCalendarReportResponses(ctx, req.user, responses, selector, req.projection.requested())
	if err != nil {
		return nil, "", err
	}
	if page.More {
		responses = append(responses, syncTruncationMarker(collectionHref))
		syncToken = buildSyncPageToken("cal", req.cal.ID, position, page.Last)
	}
	return responses, syncToken, nil
}
