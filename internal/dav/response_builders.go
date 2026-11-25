package dav

import (
	"context"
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
	if err != nil {
		return response{Href: href, Status: "HTTP/1.1 500 Internal Server Error"}
	}
	return resourceResponse(href, etagProp(event.ETag, rawData, true))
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

func (h *DavServer) finishReportResponses(ctx context.Context, user *store.User, responses []response, selector propertySelector, calendarData bool, addressData *addressDataQuery) ([]response, error) {
	responses, limitExceeded := h.capMultistatusResponses(responses)
	if limitExceeded {
		return responses, nil
	}
	request := propfindRequestForReport(selector, calendarData, addressData)
	if request == nil {
		return responses, nil
	}
	if err := h.decoratePropfindResponses(ctx, nil, user, responses, decorationMaskFor(request)); err != nil {
		return nil, err
	}
	switch {
	case request.AllProp != nil:
		// RFC 4918 §9.1 allprop, with the CalDAV and CardDAV exclusions the two
		// specifications state for it; CALDAV:calendar-data is a report
		// selector rather than a property, so it goes too.
		stripCalendarAllprop(responses)
		stripAddressBookAllprop(responses)
	case request.PropName != nil:
		for i := range responses {
			if len(responses[i].Propstat) != 0 {
				responses[i] = propnamePropfindResponse(responses[i])
			}
		}
	default:
		for i := range responses {
			if len(responses[i].Propstat) != 0 {
				filtered, err := filterPropfindResponse(ctx, responses[i], request)
				if err != nil {
					return nil, err
				}
				responses[i] = filtered
			}
		}
	}
	return responses, nil
}

func (h *DavServer) finishCalendarReportResponses(ctx context.Context, user *store.User, responses []response, selector propertySelector, calendarData bool) ([]response, error) {
	if !selector.AllProp && !selector.PropName && selector.Prop == nil {
		for i := range responses {
			if len(responses[i].Propstat) == 0 {
				continue
			}
			responses[i].Propstat = nil
			responses[i].Status = httpStatusOK
		}
	}
	return h.finishReportResponses(ctx, user, responses, selector, calendarData, nil)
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
