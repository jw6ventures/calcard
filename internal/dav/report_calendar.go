package dav

import (
	"context"
	"errors"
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
		events, err := h.store.Events.ListMetadataByResourceNames(ctx, cal.ID, []string{targetResource})
		if err != nil {
			return reportAnswer{}, fmt.Errorf("failed to fetch event: %w", err)
		}
		if len(events) == 0 {
			return reportAnswer{}, store.ErrNotFound
		}
	}
	// The §7.3 zone every floating value in this report resolves against, the
	// filter's and the projection's alike -- carried on the projection so the
	// two cannot be given different readings of the same request. Only
	// calendar-query carries a CALDAV:timezone of its own; the other reports
	// fall back to the collection property, as §7.3 orders.
	req := calendarReportRequest{
		user:           user,
		cal:            cal,
		principalHref:  principalHref,
		collectionPath: responsePath,
		targetResource: targetResource,
		targetHref:     reportTargetHref(request, targetResource),
		filterWork:     davRequestStateFromContext(ctx).requestWork(ctx, reportWorkBudget),
		projection:     newCalendarDataProjection(reportCalendarData(report), reportFloatingZone(report.Timezone, cal.Timezone)).withPool(reportProjectionWork(ctx)),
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
	// filterWork is the recurrence and observance budget the filter judges
	// resources on. The projection draws on a pool of its own
	// (reportProjectionWork), so expanding the responses of early matches
	// can never leave a later resource kept unjudged: which resources match
	// does not depend on what the answer projects.
	filterWork *ical.RequestWork
	projection calendarDataProjection
	selector   propertySelector
	// request is the HTTP request the report arrived on, which multiget needs to
	// resolve a DAV:href naming an absolute URI against.
	request *http.Request
}

// reportProjectionWork is the recurrence and observance budget a REPORT's
// CALDAV:calendar-data projections draw on: a pool of reportWorkBudget units
// of their own, beside the request's pool the filter judges on, so the
// expansions an answer carries cannot spend the work its filter needs. The
// report's recurrence work is bounded by the two together. Outside a DAV
// request, where the request pool is nil, so is this one.
func reportProjectionWork(ctx context.Context) *ical.RequestWork {
	if davRequestStateFromContext(ctx) == nil {
		return nil
	}
	return ical.NewRequestWork(ctx, reportWorkBudget)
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
			return ical.UnescapeText(property.value)
		}
		return property.value
	}
	if calendarTextProperties.contains(property.name) {
		return ical.UnescapeText(property.value)
	}
	if _, standard := knownICalendarProperties[property.name]; !standard {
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

// calendarQuery answers a calendar-query run against a collection (RFC 4791
// §7.8). The collection is read in keyset pages of metadata, and each
// readable resource's stored object is read, in bounded batches from the
// request's snapshot (memberBodyStream), only when the filter must judge it or its
// calendar data is sent: a query reporting entity tags under the bare
// VCALENDAR filter reads no object at all. A batch is judged whole before any
// of it is projected, and each match's response is then built, finished and
// charged to the multistatus byte budget before it is kept; an object is
// dropped once its response is built.
//
// The DAV:number-of-matches-within-limits precondition outranks the byte
// ceiling: an answer refused for its match count is refused so whatever its
// size. Once the budget is spent the query builds nothing more but still
// judges and counts what follows, within the candidate-row and recurrence
// budgets, so a match set past the limit answers 403 rather than 507 however
// early the budget ran out.
func (h *DavServer) calendarQuery(ctx context.Context, req calendarReportRequest, filter *calFilter) ([]response, error) {
	if req.targetResource != "" {
		return h.calendarObjectQuery(ctx, req, filter)
	}
	baseHref := strings.TrimSuffix(req.collectionPath, "/") + "/"
	query := h.newCalendarQueryRun(req, filter, func(event store.Event) string {
		return calendarObjectHref(baseHref, eventResourceName(event))
	})
	databaseFilter, _ := eventFilterFromCalFilter(filter)
	rowLimit := h.reportCandidateRowLimit()
	afterID := int64(0)
	scanned := 0
	for {
		events, err := h.store.Events.ListMetadataForCalendarPageAfter(ctx, req.cal.ID, afterID, multistatusPageSize, databaseFilter)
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
		if err := query.page(ctx, events); err != nil {
			return nil, err
		}
		lastID := events[len(events)-1].ID
		if lastID <= afterID || len(events) < multistatusPageSize {
			break
		}
		afterID = lastID
	}
	return query.result()
}

// calendarQueryRun is one calendar-query over a collection's pages.
type calendarQueryRun struct {
	h      *DavServer
	req    calendarReportRequest
	kind   memberKind[store.Event]
	filter *calFilter
	// filterReadsBody says whether the filter judges a resource by its stored
	// object (calendarFilterNeedsBody); without it every readable resource
	// matches.
	filterReadsBody bool
	matches         *calendarMatches
}

func (h *DavServer) newCalendarQueryRun(req calendarReportRequest, filter *calFilter, href func(store.Event) string) *calendarQueryRun {
	return &calendarQueryRun{
		h:               h,
		req:             req,
		kind:            h.calendarMemberKind(req.user, req.cal),
		filter:          filter,
		filterReadsBody: calendarFilterNeedsBody(filter),
		matches:         h.newCalendarMatches(req.user, req.selector, req.projection, href),
	}
}

// page answers the resources of one metadata page.
func (q *calendarQueryRun) page(ctx context.Context, page []store.Event) error {
	readable, _, err := q.kind.readable(ctx, page)
	if err != nil {
		return err
	}
	if !q.filterReadsBody {
		// Every readable resource matches, so the page is counted before any
		// of it is read or built.
		if err := q.matches.count(len(readable)); err != nil {
			return err
		}
		if q.matches.out.overflowed {
			return nil
		}
		if !q.matches.dataSent {
			rows := make([]store.Event, len(readable))
			for i := range readable {
				rows[i] = readable[i].row
			}
			return q.matches.answer(ctx, rows)
		}
	}
	bodies := newMemberBodyStream(q.kind, readable, q.h.reportBodyBatchBytes())
	for !bodies.done() {
		if !q.filterReadsBody && q.matches.out.overflowed {
			return nil
		}
		outcomes, err := bodies.read(ctx)
		if err != nil {
			return err
		}
		matched, err := q.judge(ctx, foundRows(outcomes))
		if err != nil {
			return err
		}
		if err := q.matches.answer(ctx, matched); err != nil {
			return err
		}
	}
	return nil
}

// judge keeps the events the filter matches, counting each against the
// limit, and returns them unless the budget is already spent. A whole batch
// is judged before any of it is projected. A recurring resource can take
// milliseconds to judge, so the request is checked before each one for the
// reason applyCalendarFilter does.
func (q *calendarQueryRun) judge(ctx context.Context, events []store.Event) ([]store.Event, error) {
	if !q.filterReadsBody {
		return events, nil
	}
	matched := events[:0]
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		keep, err := calendarFilterKeeps(event, q.filter, q.req.projection.zone, q.req.filterWork)
		if err != nil {
			return nil, err
		}
		if !keep {
			continue
		}
		if err := q.matches.count(1); err != nil {
			return nil, err
		}
		if !q.matches.out.overflowed {
			matched = append(matched, event)
		}
	}
	return matched, nil
}

// result is the query's answer: errMultistatusTooLarge once its responses
// passed the byte ceiling.
func (q *calendarQueryRun) result() ([]response, error) {
	return q.matches.result()
}

// calendarMatches answers the resources a calendar REPORT matched, in order,
// counting them against the response limit (DAV:number-of-matches-within-
// limits). Each is built, finished and charged to the byte budget before it
// is kept; once the budget is spent the matches are still counted and no
// longer built.
type calendarMatches struct {
	out        *reportResponseBuilder
	projection calendarDataProjection
	// dataSent says whether the answer carries calendar data
	// (calendarDataSent).
	dataSent   bool
	href       func(store.Event) string
	maxMatches int
	matched    int
}

func (h *DavServer) newCalendarMatches(user *store.User, selector propertySelector, projection calendarDataProjection, href func(store.Event) string) *calendarMatches {
	return &calendarMatches{
		out:        h.newReportResponseBuilder(h.newReportResponseFinisher(user, selector, projection.requested(), nil, true)),
		projection: projection,
		dataSent:   calendarDataSent(selector, projection),
		href:       href,
		maxMatches: h.maxReportResponses(),
	}
}

// count records n more matches, refusing a set past the limit.
func (m *calendarMatches) count(n int) error {
	m.matched += n
	if m.matched > m.maxMatches {
		return errNumberOfMatchesExceeded
	}
	return nil
}

// answer builds the responses of events, already counted, while the budget
// lasts.
func (m *calendarMatches) answer(ctx context.Context, events []store.Event) error {
	return putCalendarResources(ctx, m.out, events, m.href, m.projection, m.dataSent)
}

func (m *calendarMatches) result() ([]response, error) {
	if m.out.overflowed {
		return nil, errMultistatusTooLarge
	}
	return m.out.responses, nil
}

// calendarResourceReportResponses answers events, matched in memory, as a
// calendar REPORT answers its matches (calendarMatches): a set past the
// response limit is refused, and each response is built and charged in turn.
func (h *DavServer) calendarResourceReportResponses(ctx context.Context, user *store.User, base string, events []store.Event, selector propertySelector, projection calendarDataProjection) ([]response, error) {
	baseHref := strings.TrimSuffix(base, "/") + "/"
	matches := h.newCalendarMatches(user, selector, projection, func(event store.Event) string {
		return calendarObjectHref(baseHref, eventResourceName(event))
	})
	if err := matches.count(len(events)); err != nil {
		return nil, err
	}
	for start := 0; start < len(events) && !matches.out.overflowed; start += multistatusPageSize {
		if err := matches.answer(ctx, events[start:min(start+multistatusPageSize, len(events))]); err != nil {
			return nil, err
		}
	}
	return matches.result()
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
	// resolved once, and each resource it names is read once for the whole
	// request: its metadata and ACL entries in batches, and its stored object
	// only when calendar data is sent, in bounded batches from the request's
	// snapshot, as the hrefs naming it are answered.
	resolved := make([]resolvedObjectHref, len(hrefs))
	names := make([]string, len(hrefs))
	for i, href := range hrefs {
		target, ok := h.resolveCalendarHrefForRequest(href, req.request)
		resolved[i] = target
		if !ok {
			continue
		}
		inCollection, err := h.calendarSegmentNames(ctx, req.user, target.Segment, req.cal.ID)
		if err != nil {
			return nil, err
		}
		if !inCollection {
			continue
		}
		name, err := h.resolveMemberName(ctx, davPathCalendar, req.cal.ID, target.MemberSegment)
		if err != nil {
			return nil, err
		}
		target.ResourceName = name
		resolved[i] = target
		if multigetHrefInScope(req.targetResource, name) {
			names[i] = name
		}
	}
	kind := h.calendarMemberKind(req.user, req.cal)
	members := newMultigetMembers[store.Event](names)
	if err := h.readCalendarMultigetMembers(ctx, req, kind, members); err != nil {
		return nil, err
	}
	// RFC 4791 §7.9: each response names its resource by the href the client
	// sent, so the client can match it to its request.
	members.settle(func(i int) string { return resolved[i].Path })
	// Every response is finished and charged to the byte budget as it is
	// built, so a multiget naming thousands of large events stops with the
	// encoder's 507 once what it has built passes the multistatus ceiling,
	// before it reads or projects the objects that follow.
	dataSent := calendarDataSent(req.selector, req.projection)
	out := h.newReportResponseBuilder(h.newReportResponseFinisher(req.user, req.selector, req.projection.requested(), nil, true))
	run := &multigetRun[store.Event]{
		members: members,
		out:     out,
		build: func(href string, event store.Event) (response, error) {
			return calendarReportResourceResponse(out, href, event, req.projection, dataSent)
		},
	}
	if dataSent {
		run.bodies = newMemberBodyStream(kind, members.readableMembers(), h.reportBodyBatchBytes())
	}
	for i := range hrefs {
		var err error
		if names[i] == "" {
			// RFC 4791 §7.9: every requested href needs a DAV:response, so an
			// unresolvable or out-of-scope one reports 404 under the best href
			// the request gives us instead of being dropped.
			err = out.putFinished(response{Href: multiGetFallbackHref(hrefs[i], resolved[i].Path, req.collectionPath), Status: httpStatusNotFound})
		} else {
			err = run.respond(ctx, i, resolved[i].Path)
		}
		if err != nil {
			return nil, err
		}
	}
	return out.responses, nil
}

// readCalendarMultigetMembers reads the metadata of every resource a
// calendar-multiget names, and decides once whether the requester may read
// each, a batch of names at a time.
func (h *DavServer) readCalendarMultigetMembers(ctx context.Context, req calendarReportRequest, kind memberKind[store.Event], members *multigetMembers[store.Event]) error {
	names := members.distinctNames()
	for start := 0; start < len(names); start += multistatusPageSize {
		events, err := h.store.Events.ListMetadataByResourceNames(ctx, req.cal.ID, names[start:min(start+multistatusPageSize, len(names))])
		if err != nil {
			return fmt.Errorf("failed to fetch events: %w", err)
		}
		if len(events) == 0 {
			continue
		}
		access, err := kind.authorize(ctx, events)
		if err != nil {
			return err
		}
		for i, event := range events {
			members.add(eventResourceName(event), reportMember[store.Event]{row: event}, access[i] == memberAccessGranted)
		}
	}
	return nil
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
// The resource is read as a collection query reads its members -- its
// metadata decided first, its object read from the same snapshot -- and
// answered under the Request-URI.
func (h *DavServer) calendarObjectQuery(ctx context.Context, req calendarReportRequest, filter *calFilter) ([]response, error) {
	events, err := h.store.Events.ListMetadataByResourceNames(ctx, req.cal.ID, []string{req.targetResource})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch event: %w", err)
	}
	query := h.newCalendarQueryRun(req, filter, func(store.Event) string { return req.targetHref })
	if err := query.page(ctx, events); err != nil {
		return nil, err
	}
	return query.result()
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
//
// A member, or a tombstone, whose name has no path of its own
// (addressableMemberName) is passed over: no href can name it, so the page
// neither lists it nor reports it removed, and the cursor still moves past it.
func (h *DavServer) calendarSyncPage(ctx context.Context, req calendarReportRequest, report reportRequest, position syncPosition, limit int) ([]response, string, error) {
	page, err := h.store.Events.ListChangesAfter(ctx, req.cal.ID, position.after, !position.fresh, limit)
	if err != nil {
		return nil, "", fmt.Errorf("failed to list changes: %w", err)
	}
	members := addressableMembers(page.Members, eventResourceName)
	kind := h.calendarMemberKind(req.user, req.cal)
	readable, access, err := kind.readable(ctx, members)
	if err != nil {
		return nil, "", err
	}

	collectionHref := strings.TrimSuffix(req.collectionPath, "/") + "/"
	syncToken := buildSyncToken("cal", req.cal.ID, req.cal.UpdatedAt)
	selector := propertySelector{Prop: report.Prop}
	out := h.newReportResponseBuilder(h.newReportResponseFinisher(req.user, selector, req.projection.requested(), nil, true))
	if !page.More {
		collection := calendarCollectionResponseWithPrivileges(collectionHref, req.cal.Name, req.cal.Calendar, req.principalHref, syncToken, strconv.FormatInt(req.cal.CTag, 10), req.cal.EffectivePrivileges())
		if err := out.add(ctx, []response{collection}); err != nil && !errors.Is(err, errMultistatusTooLarge) {
			return nil, "", err
		}
	}
	// The page's members are read without their objects. Their responses are
	// built and kept one at a time -- the objects read in bounded batches when
	// calendar data is sent -- only while what they carry fits the
	// multistatus ceiling: a page whose responses pass it cannot be encoded
	// whatever follows, so fitSyncPage reads a smaller one, scaled by the
	// leading responses that fitted, and the rest of this page is never read
	// or projected.
	if err := h.addCalendarSyncMembers(ctx, req, kind, out, collectionHref, readable, calendarDataSent(selector, req.projection)); err != nil {
		return nil, "", err
	}
	if out.overflowed {
		return nil, "", &syncPageOverflow{fitted: len(out.responses)}
	}
	responses := out.responses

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
	if !position.fresh {
		for i, event := range members {
			if access[i] != memberAccessGranted {
				report404(eventResourceName(event))
			}
		}
	}
	for _, tombstone := range page.Removals {
		if name := deletedResourceName(tombstone); addressableMemberName(name) {
			report404(name)
		}
	}

	if page.More {
		responses = append(responses, syncTruncationMarker(collectionHref))
		syncToken = buildSyncPageToken("cal", req.cal.ID, position, page.Last)
	}
	return responses, syncToken, nil
}

// addressableMembers keeps the rows whose names address them
// (addressableMemberName), in order.
func addressableMembers[T any](rows []T, name func(T) string) []T {
	kept := make([]T, 0, len(rows))
	for _, row := range rows {
		if addressableMemberName(name(row)) {
			kept = append(kept, row)
		}
	}
	return kept
}

// addCalendarSyncMembers adds the responses of a sync page's readable members
// to out until the multistatus ceiling is passed. The request's snapshot
// holds every member the change stream listed, so none is ever omitted: a
// member the body read cannot find fails the page rather than letting its
// token advance past a change the client never saw (RFC 6578 §3.4, §3.6).
// Only unaddressable rows were passed over, by calendarSyncPage.
func (h *DavServer) addCalendarSyncMembers(ctx context.Context, req calendarReportRequest, kind memberKind[store.Event], out *reportResponseBuilder, collectionHref string, members []reportMember[store.Event], dataSent bool) error {
	href := func(event store.Event) string { return calendarObjectHref(collectionHref, eventResourceName(event)) }
	if !dataSent {
		for start := 0; start < len(members) && !out.overflowed; start += multistatusPageSize {
			batch := members[start:min(start+multistatusPageSize, len(members))]
			built := make([]response, len(batch))
			for i, member := range batch {
				built[i] = resourceResponse(href(member.row), etagProp(member.row.ETag, "", true))
			}
			if err := out.add(ctx, built); err != nil && !errors.Is(err, errMultistatusTooLarge) {
				return err
			}
		}
		return nil
	}
	bodies := newMemberBodyStream(kind, members, h.reportBodyBatchBytes())
	for !bodies.done() && !out.overflowed {
		outcomes, err := bodies.read(ctx)
		if err != nil {
			return err
		}
		if err := putCalendarResources(ctx, out, foundRows(outcomes), href, req.projection, true); err != nil {
			return err
		}
	}
	return nil
}

// foundRows lists the rows of the outcomes, in order.
func foundRows[T any](outcomes []bodyOutcome[T]) []T {
	rows := make([]T, len(outcomes))
	for i, outcome := range outcomes {
		rows[i] = outcome.row
	}
	return rows
}

// putCalendarResources builds, finishes and keeps the responses of events,
// in order, reading their decoration in one pass first. It stops without
// error at the first that would pass out's budget, leaving out overflowed.
func putCalendarResources(ctx context.Context, out *reportResponseBuilder, events []store.Event, href func(store.Event) string, projection calendarDataProjection, dataSent bool) error {
	if out.overflowed || len(events) == 0 {
		return nil
	}
	hrefs := make([]string, len(events))
	for i := range events {
		hrefs[i] = href(events[i])
	}
	if err := out.prepare(ctx, hrefs); err != nil {
		if errors.Is(err, errMultistatusTooLarge) {
			return nil
		}
		return err
	}
	for i := range events {
		if err := putPreparedCalendarResource(ctx, out, events[i], func(store.Event) string { return hrefs[i] }, projection, dataSent); err != nil || out.overflowed {
			return err
		}
	}
	return nil
}

// putPreparedCalendarResource builds, finishes and keeps the response of one
// event whose decoration out has readied. It returns nil, leaving out
// overflowed, when the response would pass out's budget, and does nothing
// once out has overflowed.
func putPreparedCalendarResource(ctx context.Context, out *reportResponseBuilder, event store.Event, href func(store.Event) string, projection calendarDataProjection, dataSent bool) error {
	if out.overflowed {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	resp, err := calendarReportResourceResponse(out, href(event), event, projection, dataSent)
	if err == nil {
		err = out.put(ctx, resp)
	}
	if errors.Is(err, errMultistatusTooLarge) {
		return nil
	}
	return err
}
