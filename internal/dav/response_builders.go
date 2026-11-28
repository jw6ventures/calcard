package dav

import (
	"context"
	"errors"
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
// event, in the form it is built before out finishes it. The calendar data is
// projected only when dataSent (calendarDataSent): data the selection drops
// is never sent, so it is neither projected nor kept, and event may then be
// read without its body.
//
// A projection is bounded by what out's byte budget has left: an expansion
// whose output alone would pass it cannot fit the answer, so it is stopped
// there rather than built whole, and the budget is marked spent
// (errMultistatusTooLarge).
func calendarReportResourceResponse(out *reportResponseBuilder, href string, event store.Event, projection calendarDataProjection, dataSent bool) (response, error) {
	if !dataSent {
		return resourceResponse(href, etagProp(event.ETag, "", true)), nil
	}
	data, err := filterICalendarData(event.RawICAL, projection.withOutputLimit(max(out.remaining(), 1)))
	if errors.Is(err, errMultistatusTooLarge) {
		return response{}, out.overflow()
	}
	return calendarDataResponse(href, event.ETag, data, err == nil), nil
}

// addressDataBuilt reports whether buildAddressObjectReportResponse builds a
// response carrying the card's data: without any DAV:prop, or with
// CARDDAV:address-data selected. Otherwise the card may be read without its
// body.
func addressDataBuilt(req *reportProp, topLevelAddressData *addressDataQuery) bool {
	return req == nil || effectiveAddressDataRequest(req, topLevelAddressData) != nil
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
// selection names, then filtered to it. A report finishes each response as it
// builds it, so the octets it charges to the multistatus byte budget, and the
// memory it holds, are those of the answer rather than of the resources as
// stored.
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
		mask:          decorationMaskFor(request),
	}
}

// finishOne puts resp into its final form. decoration, when set, is what
// prepareDecoration read for a batch of responses holding resp's href;
// without it the decoration resp needs is read for resp alone.
func (f *reportResponseFinisher) finishOne(ctx context.Context, decoration *propDecoration, resp response) (response, error) {
	if len(resp.Propstat) == 0 {
		return resp, nil
	}
	if f.dropPropstats {
		resp.Propstat = nil
		resp.Status = httpStatusOK
		return resp, nil
	}
	if f.request == nil {
		return resp, nil
	}
	one := []response{resp}
	if f.decorate {
		if decoration == nil {
			prepared, err := f.h.prepareDecoration(ctx, f.user, one, f.mask)
			if err != nil {
				return response{}, err
			}
			decoration = &prepared
		}
		if err := f.h.applyDecoration(*decoration, nil, f.user, one, f.mask); err != nil {
			return response{}, err
		}
	}
	switch {
	case f.request.AllProp != nil:
		// RFC 4918 §9.1 allprop, with the CalDAV and CardDAV exclusions the two
		// specifications state for it; CALDAV:calendar-data is a report
		// selector rather than a property, so it goes too.
		stripCalendarAllprop(one)
		stripAddressBookAllprop(one)
		return one[0], nil
	case f.request.PropName != nil:
		return propnamePropfindResponse(resp), nil
	default:
		return filterPropfindResponse(ctx, resp, f.request)
	}
}

// prepare reads, in one pass, what finishing the responses at hrefs will
// decorate them with, or nothing when the selection needs no decoration.
func (f *reportResponseFinisher) prepare(ctx context.Context, hrefs []string) (*propDecoration, error) {
	if f.request == nil || f.dropPropstats || !f.decorate || len(hrefs) == 0 {
		return nil, nil
	}
	skeletons := make([]response, len(hrefs))
	for i, href := range hrefs {
		skeletons[i] = response{Href: href, Propstat: []propstat{{Status: httpStatusOK}}}
	}
	decoration, err := f.h.prepareDecoration(ctx, f.user, skeletons, f.mask)
	if err != nil {
		return nil, err
	}
	return &decoration, nil
}

// reportResponseBuilder collects the responses a REPORT answers with. Each is
// built, finished and charged to the multistatus byte budget one at a time,
// and kept only once it is known to fit: a report that passes the budget
// stops before it keeps, or builds, anything more.
type reportResponseBuilder struct {
	finisher  *reportResponseFinisher
	budget    *multistatusByteBudget
	responses []response
	// decoration is what prepare read for the batch being built.
	decoration *propDecoration
	// overflowed is set once a response would have passed the budget. The
	// answer then cannot be encoded whatever follows; a calendar-query still
	// counts its matches, and a sync page is read again smaller.
	overflowed bool
}

// newReportResponseBuilder starts a builder whose finisher reads the dead
// properties it decorates with only up to what the builder's byte budget has
// left, so a batch of large stored values is refused before it is read whole.
func (h *DavServer) newReportResponseBuilder(finisher *reportResponseFinisher) *reportResponseBuilder {
	b := &reportResponseBuilder{finisher: finisher, budget: h.newMultistatusByteBudget()}
	finisher.mask.deadBudget = b.budget
	return b
}

// prepare readies the builder for a batch of responses at hrefs, reading the
// decoration they need in one pass. Decoration past the byte budget leaves
// the builder overflowed, as a response past it does.
func (b *reportResponseBuilder) prepare(ctx context.Context, hrefs []string) error {
	decoration, err := b.finisher.prepare(ctx, hrefs)
	if errors.Is(err, errMultistatusTooLarge) {
		return b.overflow()
	}
	if err != nil {
		return err
	}
	b.decoration = decoration
	return nil
}

// remaining is how many octets the budget has left.
func (b *reportResponseBuilder) remaining() int {
	return b.budget.remaining
}

// overflow records that a response could not fit before it was built, and
// returns errMultistatusTooLarge.
func (b *reportResponseBuilder) overflow() error {
	b.overflowed = true
	b.budget.remaining = -1
	return errMultistatusTooLarge
}

// finish puts resp into its final form without charging or keeping it. A
// finish the byte budget refuses leaves the builder overflowed.
func (b *reportResponseBuilder) finish(ctx context.Context, resp response) (response, error) {
	finished, err := b.finisher.finishOne(ctx, b.decoration, resp)
	if errors.Is(err, errMultistatusTooLarge) {
		return response{}, b.overflow()
	}
	return finished, err
}

// put finishes resp and keeps it, charged to the budget. A response past the
// budget is not kept: put marks the builder overflowed and returns
// errMultistatusTooLarge.
func (b *reportResponseBuilder) put(ctx context.Context, resp response) error {
	if b.overflowed {
		return errMultistatusTooLarge
	}
	finished, err := b.finish(ctx, resp)
	if err != nil {
		return err
	}
	return b.putFinished(finished)
}

// putFinished is put for a response already in its final form.
func (b *reportResponseBuilder) putFinished(resp response) error {
	if b.overflowed {
		return errMultistatusTooLarge
	}
	if err := b.budget.spend(resp); err != nil {
		if errors.Is(err, errMultistatusTooLarge) {
			return b.overflow()
		}
		return err
	}
	b.responses = append(b.responses, resp)
	return nil
}

// add puts each response of batch in order, reading their decoration in one
// pass first, and stops at the first that does not fit.
func (b *reportResponseBuilder) add(ctx context.Context, batch []response) error {
	hrefs := make([]string, len(batch))
	for i := range batch {
		hrefs[i] = batch[i].Href
	}
	if err := b.prepare(ctx, hrefs); err != nil {
		return err
	}
	for _, resp := range batch {
		if err := b.put(ctx, resp); err != nil {
			return err
		}
	}
	return nil
}

// keep finishes resp and keeps it uncharged: a response the answer may still
// trim away, which the encoder's ceiling bounds if it stays.
func (b *reportResponseBuilder) keep(ctx context.Context, resp response) error {
	finished, err := b.finish(ctx, resp)
	if err != nil {
		return err
	}
	b.responses = append(b.responses, finished)
	return nil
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
