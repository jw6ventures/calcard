package dav

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

func eventResourceName(ev store.Event) string {
	if ev.ResourceName != "" {
		return ev.ResourceName
	}
	return ev.UID
}

// deletedResourceName is the name a tombstone frees, read as the member it
// records was named.
func deletedResourceName(tombstone store.DeletedResource) string {
	if tombstone.ResourceName != "" {
		return tombstone.ResourceName
	}
	return tombstone.UID
}

func contactResourceName(contact store.Contact) string {
	if contact.ResourceName != "" {
		return contact.ResourceName
	}
	return contact.UID
}

// calendarObjectHref and addressObjectHref name one object resource inside a
// collection. A resource name comes from the last path segment of the PUT that
// created it, so it can hold a character no URI path segment may carry
// literally; RFC 4918 §8.3 makes DAV:href a URI, so it is percent-encoded here.
// Every PROPFIND and REPORT goes through these two, because a client matches
// the hrefs one of them returns against the hrefs another returns for the same
// resource.
func calendarObjectHref(collectionHref, resourceName string) string {
	return objectHref(collectionHref, resourceName, ".ics")
}

func addressObjectHref(collectionHref, resourceName string) string {
	return objectHref(collectionHref, resourceName, ".vcf")
}

func objectHref(collectionHref, resourceName, extension string) string {
	return strings.TrimSuffix(collectionHref, "/") + "/" + url.PathEscape(resourceName) + extension
}

// requestCollectionHref is the href of the collection the decoded, cleaned
// Request-URI path names or holds a member of, in the Request-URI's own
// spelling of that collection, percent-encoded (RFC 3986 §2.1). The responses
// to a request are rooted at it so that they name what the client asked for:
// RFC 4918 §8.3 has the client resolve them against the Request-URI, and
// dav4jvm reads a response as the collection's own only when its href equals
// the request URL, and as a member only when it shares the request's path.
func requestCollectionHref(cleanPath string) string {
	target := parseDAVTarget(cleanPath)
	prefix := prefixForDomain(target.Domain)
	switch {
	case prefix == "":
		return ensureCollectionHref(escapeDAVPath(cleanDAVPath(cleanPath)))
	case target.CollectionSegment == "":
		return prefix + "/"
	}
	return escapeDAVPath(prefix+"/"+target.CollectionSegment) + "/"
}

// requestObjectHref is the href naming the object resource at the decoded,
// cleaned Request-URI path, spelled as the request spelled it: a member
// segment the request wrote with %2F keeps it.
func requestObjectHref(ctx context.Context, cleanPath string) string {
	if target := parsedDAVTarget(ctx, cleanPath); target.Resource {
		return requestCollectionHref(cleanPath) + url.PathEscape(target.MemberSegment)
	}
	return escapeDAVPath(cleanDAVPath(cleanPath))
}

// requestResourceHref is the href naming the resource the decoded, cleaned
// Request-URI path names, in the request's spelling: an object resource's path
// as it is, any other resource's with the trailing slash RFC 4918 §5.2 gives a
// collection.
func requestResourceHref(ctx context.Context, cleanPath string) string {
	if target := parsedDAVTarget(ctx, cleanPath); target.Valid && target.Resource {
		return requestObjectHref(ctx, cleanPath)
	}
	return requestCollectionHref(cleanPath)
}

// setCollectionContentLocation names, in Content-Location, the trailing-slash
// form of a collection the Request-URI reached without one, as RFC 4918 §5.2
// asks of a server that serves such a request as the collection.
func setCollectionContentLocation(w http.ResponseWriter, r *http.Request) {
	if r == nil || r.URL == nil || strings.HasSuffix(r.URL.Path, "/") {
		return
	}
	cleanPath := cleanDAVPath(r.URL.Path)
	target := parseDAVTarget(cleanPath)
	collection := (target.Valid && !target.Resource) || cleanPath == "/dav" || strings.HasPrefix(cleanPath, "/dav/principals")
	if collection {
		w.Header().Set("Content-Location", requestCollectionHref(cleanPath))
	}
}

// createdMemberLocation is the Location a 201 creating the member at the
// decoded path carries: the href the member is listed by, under the request's
// spelling of its collection. The bool is false when that href is the path
// itself, which a 201 then identifies without a Location (RFC 9110 §15.3.2).
func createdMemberLocation(decodedPath string) (string, bool) {
	cleanPath := cleanDAVPath(decodedPath)
	target := parseDAVTarget(cleanPath)
	if !target.Valid || !target.Resource {
		return escapeDAVPath(cleanPath), false
	}
	href := objectHref(requestCollectionHref(cleanPath), target.ResourceName, memberExtension(target.Domain))
	return href, href != escapeDAVPath(cleanPath)
}

func calendarResourceResponsesFilteredLimit(base string, events []store.Event, projection calendarDataProjection, limit int) []response {
	baseHref := strings.TrimSuffix(base, "/") + "/"
	if limit <= 0 {
		return nil
	}
	if limit > len(events) {
		limit = len(events)
	}
	responses := make([]response, 0, limit)
	for _, ev := range events {
		if len(responses) >= limit {
			break
		}
		href := calendarObjectHref(baseHref, eventResourceName(ev))
		responses = append(responses, rawCalendarResourceReportResponse(href, ev, projection))
	}
	return responses
}

func (h *DavServer) calendarResourceReportResponses(ctx context.Context, user *store.User, base string, events []store.Event, selector propertySelector, projection calendarDataProjection) ([]response, error) {
	responses, err := rawCalendarResourceReportResponsesLimit(ctx, base, events, projection, h.multistatusBuildLimit())
	if err != nil {
		return nil, err
	}
	// One response past the limit is built so the overflow can be told from a
	// match set that ends exactly on it, and the report answers the §7.8
	// postcondition rather than a set trimmed to fit.
	if len(responses) > h.maxReportResponses() {
		return nil, errNumberOfMatchesExceeded
	}
	return h.finishCalendarReportResponses(ctx, user, responses, selector, projection.requested())
}

// rawCalendarResourceReportResponsesLimit builds up to limit responses, each
// carrying calendar-data projected for the report. An expanded or limited
// recurrence set can take milliseconds per resource, so the request is checked
// before each one for the reason applyCalendarFilter does.
func rawCalendarResourceReportResponsesLimit(ctx context.Context, base string, events []store.Event, projection calendarDataProjection, limit int) ([]response, error) {
	baseHref := strings.TrimSuffix(base, "/") + "/"
	if limit <= 0 {
		return nil, nil
	}
	if limit > len(events) {
		limit = len(events)
	}
	responses := make([]response, 0, limit)
	for _, ev := range events {
		if len(responses) >= limit {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		href := calendarObjectHref(baseHref, eventResourceName(ev))
		responses = append(responses, rawCalendarResourceReportResponse(href, ev, projection))
	}
	return responses, nil
}

func rawCalendarResourceReportResponse(href string, event store.Event, projection calendarDataProjection) response {
	rawData, err := filterICalendarData(event.RawICAL, projection)
	return calendarDataResponse(href, event.ETag, rawData, err == nil)
}

// calendarDataResponse is the response carrying a calendar object's projected
// data, or the 500 a projection that failed answers for that resource alone.
func calendarDataResponse(href, etag, data string, projected bool) response {
	if !projected {
		return response{Href: href, Status: "HTTP/1.1 500 Internal Server Error"}
	}
	return resourceResponse(href, etagProp(etag, data, true))
}

// calendarReportResourceResponse builds the response a calendar REPORT gives
// event. The calendar data is projected only when dataSent
// (calendarDataSent): data the selection drops is never sent, so it is neither
// projected nor kept, and event may then be read without its body.
func calendarReportResourceResponse(href string, event store.Event, projection calendarDataProjection, dataSent bool) response {
	if !dataSent {
		return resourceResponse(href, etagProp(event.ETag, "", true))
	}
	return rawCalendarResourceReportResponse(href, event, projection)
}

// addressDataBuilt reports whether buildAddressObjectReportResponse builds a
// response carrying the card's data: without any DAV:prop, or with
// CARDDAV:address-data selected. Otherwise the card may be read without its
// body.
func addressDataBuilt(req *reportProp, topLevelAddressData *addressDataQuery) bool {
	return req == nil || effectiveAddressDataRequest(req, topLevelAddressData) != nil
}

// reportBatches splits the members a REPORT answers for into the runs it
// builds and finishes together, in order. With bodies set each run is also
// one read of the members' stored bodies, sized by the BodySize the metadata
// read gave: at most multistatusPageSize members whose bodies together stay
// within maxBytes, or a single member larger than that.
func reportBatches[T any](members []T, bodySize func(T) int, bodies bool, maxBytes int) [][]T {
	var batches [][]T
	start, size := 0, 0
	for i, member := range members {
		next := 0
		if bodies {
			next = bodySize(member)
		}
		if i > start && (i-start >= multistatusPageSize || size+next > maxBytes) {
			batches = append(batches, members[start:i])
			start, size = i, 0
		}
		size += next
	}
	if start < len(members) {
		batches = append(batches, members[start:])
	}
	return batches
}

func eventBodySize(event store.Event) int { return event.BodySize }

func contactBodySize(contact store.Contact) int { return contact.BodySize }

// readEventBodies reads the stored objects of events, a run reportBatches
// formed from a metadata read, in one repository call, and returns them in
// the order of events. An event the read no longer finds -- deleted since its
// metadata was read -- is left out; one written since is returned as it now
// is, its entity tag and data read together.
func (h *DavServer) readEventBodies(ctx context.Context, calendarID int64, events []store.Event) ([]store.Event, error) {
	names := make([]string, len(events))
	for i := range events {
		names[i] = eventResourceName(events[i])
	}
	bodies, err := h.store.Events.ListByResourceNames(ctx, calendarID, names)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch events: %w", err)
	}
	return inNameOrder(bodies, names, eventResourceName), nil
}

// readContactBodies is readEventBodies for contacts.
func (h *DavServer) readContactBodies(ctx context.Context, addressBookID int64, contacts []store.Contact) ([]store.Contact, error) {
	names := make([]string, len(contacts))
	for i := range contacts {
		names[i] = contactResourceName(contacts[i])
	}
	bodies, err := h.store.Contacts.ListByResourceNames(ctx, addressBookID, names)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch contacts: %w", err)
	}
	return inNameOrder(bodies, names, contactResourceName), nil
}

// inNameOrder orders rows as names lists them, leaving out a name no row has.
func inNameOrder[T any](rows []T, names []string, name func(T) string) []T {
	byName := make(map[string]int, len(rows))
	for i := range rows {
		byName[name(rows[i])] = i
	}
	ordered := make([]T, 0, len(names))
	for _, n := range names {
		if i, ok := byName[n]; ok {
			ordered = append(ordered, rows[i])
		}
	}
	return ordered
}

// propfindRequestForReport turns a report's property selector into the
// PROPFIND-shaped request the response filter runs on. RFC 4791 §9.5 and §9.10
// admit DAV:allprop and DAV:propname beside DAV:prop, so all three reach the
// same filter.
func propfindRequestForReport(selector propertySelector, calendarData bool, addressData *addressDataQuery) *propfindRequest {
	switch {
	case selector.AllProp:
		return &propfindRequest{AllProp: &struct{}{}}
	case selector.PropName:
		return &propfindRequest{PropName: &struct{}{}}
	case selector.Prop == nil:
		return nil
	}
	requested := selector.Prop
	query := &propfindPropQuery{propertySelection: requested.propertySelection}
	if requested.CalendarData != nil || calendarData {
		query.CalendarData = &struct{}{}
	}
	if requested.AddressData != nil {
		query.AddressData = requested.AddressData
	} else if addressData != nil {
		query.AddressData = addressData
	}
	return &propfindRequest{Prop: query}
}

// reportResponseFinisher puts a REPORT's responses into the form the answer
// carries them in: decorated with the computed and dead properties the
// selection names, then filtered to it. A report finishes its responses a
// batch at a time as it builds them, so the octets it charges to the
// multistatus byte budget, and the memory it holds, are those of the answer
// rather than of the resources as stored.
type reportResponseFinisher struct {
	h    *DavServer
	user *store.User
	// request is the selection as a PROPFIND body, nil when the report names
	// no DAV:allprop, DAV:propname or DAV:prop.
	request *propfindRequest
	// dropPropstats is set for a calendar report selecting no properties,
	// whose resource responses carry their status alone.
	dropPropstats bool
	// decorate says whether the selection names a property
	// decoratePropfindResponses supplies (reportNeedsDecoration); mask says
	// which, and whether dead properties are read for it.
	decorate bool
	mask     propDecorationMask
}

// newReportResponseFinisher builds the finisher for a report's selection.
// calendarData and addressData are a top-level CALDAV:calendar-data or
// CARDDAV:address-data the selection answers as if DAV:prop named it; calendar
// marks a calendar report, whose responses selecting no properties drop them.
func (h *DavServer) newReportResponseFinisher(user *store.User, selector propertySelector, calendarData bool, addressData *addressDataQuery, calendar bool) *reportResponseFinisher {
	request := propfindRequestForReport(selector, calendarData, addressData)
	return &reportResponseFinisher{
		h:             h,
		user:          user,
		request:       request,
		dropPropstats: calendar && !selector.AllProp && !selector.PropName && selector.Prop == nil,
		decorate:      reportNeedsDecoration(request),
		mask:          reportDecorationMask(request),
	}
}

// finish puts responses into their final form in place.
func (f *reportResponseFinisher) finish(ctx context.Context, responses []response) error {
	if f.dropPropstats {
		for i := range responses {
			if len(responses[i].Propstat) == 0 {
				continue
			}
			responses[i].Propstat = nil
			responses[i].Status = httpStatusOK
		}
		return nil
	}
	if f.request == nil || len(responses) == 0 {
		return nil
	}
	if f.decorate {
		if err := f.h.decoratePropfindResponses(ctx, nil, f.user, responses, f.mask); err != nil {
			return err
		}
	}
	switch {
	case f.request.AllProp != nil:
		// RFC 4918 §9.1 allprop, with the CalDAV and CardDAV exclusions the two
		// specifications state for it; CALDAV:calendar-data is a report
		// selector rather than a property, so it goes too.
		stripCalendarAllprop(responses)
		stripAddressBookAllprop(responses)
	case f.request.PropName != nil:
		for i := range responses {
			if len(responses[i].Propstat) != 0 {
				responses[i] = propnamePropfindResponse(responses[i])
			}
		}
	default:
		for i := range responses {
			if len(responses[i].Propstat) != 0 {
				filtered, err := filterPropfindResponse(ctx, responses[i], f.request)
				if err != nil {
					return err
				}
				responses[i] = filtered
			}
		}
	}
	return nil
}

// reportResponseBuilder collects the responses a REPORT answers with, each
// finished, and charged to the multistatus byte budget, as it is added.
type reportResponseBuilder struct {
	finisher  *reportResponseFinisher
	budget    *multistatusByteBudget
	responses []response
}

func (h *DavServer) newReportResponseBuilder(finisher *reportResponseFinisher) *reportResponseBuilder {
	return &reportResponseBuilder{finisher: finisher, budget: h.newMultistatusByteBudget()}
}

// add finishes batch and keeps its responses in order, charging each to the
// budget. It stops at the first response past the budget with
// errMultistatusTooLarge, keeping that response, so a sync page knows how
// many it built before the ceiling; the rest of the batch is dropped.
func (b *reportResponseBuilder) add(ctx context.Context, batch []response) error {
	if err := b.finisher.finish(ctx, batch); err != nil {
		return err
	}
	for _, resp := range batch {
		b.responses = append(b.responses, resp)
		if err := b.budget.spend(resp); err != nil {
			return err
		}
	}
	return nil
}

// keep finishes batch and keeps it uncharged: responses the answer may still
// trim away, which the encoder's ceiling bounds if they stay.
func (b *reportResponseBuilder) keep(ctx context.Context, batch []response) error {
	if err := b.finisher.finish(ctx, batch); err != nil {
		return err
	}
	b.responses = append(b.responses, batch...)
	return nil
}

// finishReportResponses finishes a report's responses built whole, as
// reportResponseFinisher finishes them a batch at a time. A set past the
// response limit is returned as it is, for the caller to refuse.
func (h *DavServer) finishReportResponses(ctx context.Context, user *store.User, responses []response, selector propertySelector, calendarData bool, addressData *addressDataQuery) ([]response, error) {
	return h.finishBuiltReportResponses(ctx, responses, h.newReportResponseFinisher(user, selector, calendarData, addressData, false))
}

func (h *DavServer) finishCalendarReportResponses(ctx context.Context, user *store.User, responses []response, selector propertySelector, calendarData bool) ([]response, error) {
	return h.finishBuiltReportResponses(ctx, responses, h.newReportResponseFinisher(user, selector, calendarData, nil, true))
}

func (h *DavServer) finishBuiltReportResponses(ctx context.Context, responses []response, finisher *reportResponseFinisher) ([]response, error) {
	responses, limitExceeded := h.capMultistatusResponses(responses)
	if limitExceeded {
		return responses, nil
	}
	if err := finisher.finish(ctx, responses); err != nil {
		return nil, err
	}
	return responses, nil
}

func addressBookResourceResponsesLimit(base string, contacts []store.Contact, limit int) []response {
	baseHref := strings.TrimSuffix(base, "/") + "/"
	if limit <= 0 {
		return nil
	}
	if limit > len(contacts) {
		limit = len(contacts)
	}
	responses := make([]response, 0, limit)
	for _, c := range contacts {
		if len(responses) >= limit {
			break
		}
		href := addressObjectHref(baseHref, contactResourceName(c))
		responses = append(responses, resourceResponse(href, etagProp(c.ETag, c.RawVCard, false)))
	}
	return responses
}
